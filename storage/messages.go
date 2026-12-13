package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/wyw-ai/loom-core/wire"
)

var ErrMessageChanged = errors.New("message ID already used for different bytes")
var ErrRequestChanged = errors.New("request ID already used for a different command")

func Resource(e wire.Envelope) string {
	if e.RoutingKey == "" {
		return ""
	}
	return Digest(e.Realm, e.To, e.RoutingKey)
}
func RequestKey(e wire.Envelope, principal string) string {
	return Digest(e.Realm, e.To, e.From, principal, e.RequestID)
}
func fingerprint(e wire.Envelope) string {
	// The sender can rewrap the same command with a new message ID.
	var payload map[string]any
	d := json.NewDecoder(bytes.NewReader(e.Payload))
	d.UseNumber()
	_ = d.Decode(&payload)
	b, _ := json.Marshal([]any{e.Type, e.SchemaVersion, e.RoutingKey, e.Deadline, payload, e.Extensions})
	return Digest(string(b))
}
func (s *Store) remember(ctx context.Context, tx *sql.Tx, e wire.Envelope, raw []byte) error {
	key := Digest(e.Realm, e.From, e.To, e.MessageID)
	digest := Digest(string(raw))
	_, err := tx.ExecContext(ctx, "INSERT INTO loom_core_inbox(ns,id,digest) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", s.Namespace, key, digest)
	if err != nil {
		return err
	}
	var previous string
	if err = tx.QueryRowContext(ctx, "SELECT digest FROM loom_core_inbox WHERE ns=$1 AND id=$2", s.Namespace, key).Scan(&previous); err != nil {
		return err
	}
	if previous != digest {
		return ErrMessageChanged
	}
	return nil
}

// Accept persists the command before the transport acknowledgement. Replayed
// requests can recover their original receipt, even after a sender restart.
func (s *Store) Accept(ctx context.Context, e wire.Envelope, raw []byte, principal string) error {
	if e.Kind != "command" || principal == "" || e.Validate() != nil {
		return errors.New("invalid command")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.admit(ctx, tx, e, raw, principal, true); err != nil {
		return err
	}
	return tx.Commit()
}

// QueueLocal admits a command generated within the deployment, inside the
// caller's transaction. Its receipt stays in SQL for the originating handler.
func (s *Store) QueueLocal(ctx context.Context, tx *sql.Tx, e wire.Envelope, principal string) error {
	if e.Kind != "command" || principal == "" || e.Validate() != nil {
		return errors.New("invalid local command")
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.admit(ctx, tx, e, raw, principal, false)
}

func (s *Store) admit(ctx context.Context, tx *sql.Tx, e wire.Envelope, raw []byte, principal string, replyOnStream bool) error {
	var err error
	if err = s.remember(ctx, tx, e, raw); err != nil {
		return err
	}
	key := RequestKey(e, principal)
	fp := fingerprint(e)
	_, err = tx.ExecContext(ctx, "INSERT INTO loom_core_commands(ns,id,fingerprint,resource,source,principal,envelope,deadline,stage) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'pending') ON CONFLICT DO NOTHING", s.Namespace, key, fp, Resource(e), e.From, principal, string(raw), e.Deadline.UnixMilli())
	if err != nil {
		return err
	}
	var prior, reply string
	if err = tx.QueryRowContext(ctx, "SELECT fingerprint,reply FROM loom_core_commands WHERE ns=$1 AND id=$2", s.Namespace, key).Scan(&prior, &reply); err != nil {
		return err
	}
	if prior != fp {
		return ErrRequestChanged
	}
	if err = s.indexRequest(ctx, tx, e, "inbound", key); err != nil {
		return err
	}
	if replyOnStream && reply != "" {
		// A replay can arrive after XADD but before acknowledgement of
		// the original outbox row. Keep that acknowledgement independent.
		if err = s.enqueue(ctx, tx, randomID(), e.From, reply); err != nil {
			return err
		}
	}
	return nil
}

type Work struct {
	ID, Principal, Claim string
	Command              wire.Envelope
	Uncertain            bool
	Redelivery           bool // a repeatable delivery crossed its fence without a receipt
}

func randomID() string { var id [16]byte; rand.Read(id[:]); return hex.EncodeToString(id[:]) }

// Claim leases a pending command for a registered owner or a competing
// handler. Expired requests and abandoned dispatches may be reconciled
// without a live resource but may never be dispatched on that basis.
func (s *Store) Claim(ctx context.Context, instance string, ttl time.Duration) (Work, error) {
	w := Work{Claim: randomID()}
	now := s.now
	eligible := "(stage='pending' OR (stage IN ('claimed','dispatched','unconfirmed') AND expires<=" + now + "))"
	q := "UPDATE loom_core_commands SET claim=$1, expires=" + now + "+$2,stage=CASE WHEN stage='pending' THEN 'claimed' ELSE stage END WHERE ns=$3 AND id=(SELECT c.id FROM loom_core_commands c WHERE c.ns=$3 AND " + eligible + " AND (deadline<=" + now + " OR stage='dispatched' OR resource='' OR EXISTS(SELECT 1 FROM loom_core_cancellation x WHERE x.ns=c.ns AND x.id=c.id) OR EXISTS(SELECT 1 FROM loom_core_owners o WHERE o.ns=c.ns AND o.resource=c.resource AND o.instance=$4 AND o.expires>" + now + ")) ORDER BY deadline,id LIMIT 1) AND " + eligible + " RETURNING id,principal,envelope,stage"
	var raw, stage string
	if err := s.DB.QueryRowContext(ctx, q, w.Claim, ttl.Milliseconds(), s.Namespace, instance).Scan(&w.ID, &w.Principal, &raw, &stage); err != nil {
		return w, err
	}
	w.Uncertain = stage == "dispatched"
	w.Redelivery = stage == "unconfirmed"
	return w, json.Unmarshal([]byte(raw), &w.Command)
}
func (s *Store) Relinquish(ctx context.Context, w Work) error {
	if w.Redelivery {
		return one(s.DB.ExecContext(ctx, "UPDATE loom_core_commands SET expires=0,claim='' WHERE ns=$1 AND id=$2 AND claim=$3 AND stage='unconfirmed'", s.Namespace, w.ID, w.Claim))
	}
	return one(s.DB.ExecContext(ctx, "UPDATE loom_core_commands SET stage='pending',claim='' WHERE ns=$1 AND id=$2 AND claim=$3 AND stage='claimed'", s.Namespace, w.ID, w.Claim))
}

// BeforeDispatch is the final durable fence before an external side effect.
// Once crossed, recovery cannot treat this request as safely deliverable.
func (s *Store) BeforeDispatch(ctx context.Context, w Work, h Ownership) error {
	return s.fence(ctx, w, h, "stage='dispatched'", "stage='claimed'")
}

// BeforeDelivery is only for messages whose recipient deduplicates retries.
// An unacknowledged attempt becomes claimable by the current owner after ttl,
// even if the sender dies. It cannot reopen an ordinary BeforeDispatch fence.
func (s *Store) BeforeDelivery(ctx context.Context, w Work, h Ownership, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return errors.New("delivery lease must be at least one millisecond")
	}
	stage := "stage='claimed'"
	if w.Redelivery {
		stage = "stage='unconfirmed'"
	}
	return s.fence(ctx, w, h, "stage='unconfirmed',expires="+s.now+"+"+strconv.FormatInt(ttl.Milliseconds(), 10), stage)
}

func (s *Store) fence(ctx context.Context, w Work, h Ownership, update, stage string) error {
	q := "UPDATE loom_core_commands SET " + update + " WHERE ns=$1 AND id=$2 AND claim=$3 AND " + stage + " AND expires>" + s.now + " AND deadline>" + s.now
	args := []any{s.Namespace, w.ID, w.Claim}
	if w.Command.RoutingKey != "" {
		if Resource(w.Command) != h.Resource {
			return ErrStale
		}
		q += " AND resource=$4 AND EXISTS(SELECT 1 FROM loom_core_owners o WHERE o.ns=$1 AND o.resource=$4 AND o.instance=$5 AND o.generation=$6 AND o.expires>" + s.now + ")"
		args = append(args, h.Resource, h.Instance, h.Generation)
	} else {
		q += " AND resource=''"
	}
	q += " AND NOT EXISTS(SELECT 1 FROM loom_core_cancellation x WHERE x.ns=$1 AND x.id=$2)"
	return one(s.DB.ExecContext(ctx, q, args...))
}
func (s *Store) enqueue(ctx context.Context, tx *sql.Tx, id, to, body string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO loom_core_outbox(ns,id,destination,envelope) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", s.Namespace, id, to, body)
	return err
}
func (s *Store) Enqueue(ctx context.Context, tx *sql.Tx, e wire.Envelope) error {
	if err := e.Validate(); err != nil {
		return err
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.enqueue(ctx, tx, Digest(e.Realm, e.From, e.To, e.MessageID), e.To, string(b))
}
func (s *Store) Complete(ctx context.Context, w Work, receipt wire.Envelope) error {
	return s.complete(ctx, w, receipt, true)
}
func (s *Store) CompleteLocal(ctx context.Context, w Work, receipt wire.Envelope) error {
	return s.complete(ctx, w, receipt, false)
}
func (s *Store) LocalResponse(ctx context.Context, key string) (wire.Envelope, error) {
	var raw string
	var receipt wire.Envelope
	err := s.DB.QueryRowContext(ctx, "SELECT reply FROM loom_core_commands WHERE ns=$1 AND id=$2 AND stage='done'", s.Namespace, key).Scan(&raw)
	if err != nil {
		return receipt, err
	}
	return receipt, json.Unmarshal([]byte(raw), &receipt)
}
func (s *Store) complete(ctx context.Context, w Work, receipt wire.Envelope, replyOnStream bool) error {
	if receipt.Kind != "receipt" || receipt.Route() != w.Command.Route().Reverse() || receipt.RequestID != w.Command.RequestID || receipt.Type != w.Command.Type || receipt.SchemaVersion != w.Command.SchemaVersion {
		return errors.New("receipt does not match command")
	}
	if err := receipt.Validate(); err != nil {
		return err
	}
	b, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	err = one(tx.ExecContext(ctx, "UPDATE loom_core_commands SET stage='done',reply=$1 WHERE ns=$2 AND id=$3 AND claim=$4 AND stage IN ('claimed','dispatched','unconfirmed')", string(b), s.Namespace, w.ID, w.Claim))
	if err != nil {
		return err
	}
	if replyOnStream {
		if err = s.enqueue(ctx, tx, w.ID, receipt.To, string(b)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type Outgoing struct{ ID, Destination, Data, Claim string }

func (s *Store) Next(ctx context.Context, to string) (Outgoing, error) {
	item := Outgoing{Claim: randomID()}
	// Avoid opening a write transaction on every idle poll of every peer.
	var ready int
	if err := s.DB.QueryRowContext(ctx, "SELECT 1 FROM loom_core_outbox WHERE ns=$1 AND destination=$2 LIMIT 1", s.Namespace, to).Scan(&ready); err != nil {
		return item, err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return item, err
	}
	defer tx.Rollback()
	// The claim expires if this process dies after XADD. A delivery retry
	// then reuses the original immutable envelope, including its message ID.
	q := "INSERT INTO loom_core_sending(ns,id,claim,expires) SELECT b.ns,b.id,$1," + s.now + "+5000 FROM loom_core_outbox b WHERE b.ns=$2 AND b.destination=$3 AND NOT EXISTS(SELECT 1 FROM loom_core_sending l WHERE l.ns=b.ns AND l.id=b.id AND l.expires>" + s.now + ") ORDER BY b.id LIMIT 1 ON CONFLICT(ns,id) DO UPDATE SET claim=excluded.claim,expires=excluded.expires WHERE loom_core_sending.expires<=" + s.now + " RETURNING id"
	if err := tx.QueryRowContext(ctx, q, item.Claim, s.Namespace, to).Scan(&item.ID); err != nil {
		return item, err
	}
	if err := tx.QueryRowContext(ctx, "SELECT destination,envelope FROM loom_core_outbox WHERE ns=$1 AND id=$2", s.Namespace, item.ID).Scan(&item.Destination, &item.Data); err != nil {
		return item, err
	}
	return item, tx.Commit()
}
func (s *Store) Sent(ctx context.Context, item Outgoing) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := one(tx.ExecContext(ctx, "DELETE FROM loom_core_sending WHERE ns=$1 AND id=$2 AND claim=$3", s.Namespace, item.ID, item.Claim)); err != nil {
		return err
	}
	if err := one(tx.ExecContext(ctx, "DELETE FROM loom_core_outbox WHERE ns=$1 AND id=$2 AND envelope=$3", s.Namespace, item.ID, item.Data)); err != nil {
		return err
	}
	return tx.Commit()
}
