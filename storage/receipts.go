package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/wyw-ai/loom-core/wire"
)

var ErrUnexpectedReceipt = errors.New("unmatched or conflicting receipt")

func requestSlot(cmd wire.Envelope) string { return Digest(cmd.Realm, cmd.From, cmd.RequestID) }

// Issue records the original return address and command in the same transaction
// as the host's operation. A retransmission never invents a new binding.
func (s *Store) Issue(ctx context.Context, tx *sql.Tx, cmd wire.Envelope) error {
	if cmd.Kind != "command" || cmd.Validate() != nil {
		return errors.New("invalid outgoing request")
	}
	body, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	id := requestSlot(cmd)
	fp := Digest(cmd.To, fingerprint(cmd))
	_, err = tx.ExecContext(ctx, "INSERT INTO loom_core_requests (ns,id,fingerprint,command) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", s.Namespace, id, fp, string(body))
	if err != nil {
		return err
	}
	var prev, stored, status string
	if err = tx.QueryRowContext(ctx, "SELECT fingerprint,command,status FROM loom_core_requests WHERE ns=$1 AND id=$2", s.Namespace, id).Scan(&prev, &stored, &status); err != nil {
		return err
	}
	if fp != prev {
		return ErrRequestChanged
	}
	if err = s.indexRequest(ctx, tx, cmd, "outbound", id); err != nil {
		return err
	}
	if status != "" {
		return nil
	}
	return s.enqueue(ctx, tx, id, cmd.To, stored)
}
func (s *Store) RecordReceipt(ctx context.Context, r wire.Envelope, raw []byte) error {
	if r.Kind != "receipt" || r.Validate() != nil {
		return ErrUnexpectedReceipt
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.remember(ctx, tx, r, raw); err != nil {
		return err
	}
	id := Digest(r.Realm, r.To, r.RequestID)
	var command, previous, prior string
	var seq int64
	q := "SELECT command,status,seq,response FROM loom_core_requests WHERE ns=$1 AND id=$2"
	if s.dialect != "sqlite" {
		q += " FOR UPDATE"
	}
	err = tx.QueryRowContext(ctx, q, s.Namespace, id).Scan(&command, &prior, &seq, &previous)
	if err == sql.ErrNoRows {
		return ErrUnexpectedReceipt
	}
	if err != nil {
		return err
	}
	var cmd wire.Envelope
	if err = json.Unmarshal([]byte(command), &cmd); err != nil {
		return err
	}
	if r.Route() != cmd.Route().Reverse() || r.Type != cmd.Type || r.SchemaVersion != cmd.SchemaVersion {
		return ErrUnexpectedReceipt
	}
	if r.Seq < seq || string(raw) == previous {
		return tx.Commit()
	}
	if r.Seq == seq || terminal(prior) {
		return ErrUnexpectedReceipt
	}
	if (prior == "unknown" && !terminal(r.Status)) || (prior == "progress" && r.Status == "accepted") {
		return ErrUnexpectedReceipt
	}
	_, err = tx.ExecContext(ctx, "UPDATE loom_core_requests SET seq=$1,status=$2,response=$3 WHERE ns=$4 AND id=$5", r.Seq, r.Status, string(raw), s.Namespace, id)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func terminal(status string) bool {
	switch status {
	case "succeeded", "failed", "rejected", "cancelled":
		return true
	}
	return false
}
func (s *Store) Response(ctx context.Context, cmd wire.Envelope) (wire.Envelope, error) {
	var raw string
	var reply wire.Envelope
	err := s.DB.QueryRowContext(ctx, "SELECT response FROM loom_core_requests WHERE ns=$1 AND id=$2 AND status NOT IN ('','accepted','progress')", s.Namespace, requestSlot(cmd)).Scan(&raw)
	if err != nil {
		return reply, err
	}
	if err = json.Unmarshal([]byte(raw), &reply); err != nil {
		return reply, err
	}
	if reply.Route() != cmd.Route().Reverse() || cmd.Type != reply.Type {
		return wire.Envelope{}, ErrUnexpectedReceipt
	}
	return reply, nil
}
