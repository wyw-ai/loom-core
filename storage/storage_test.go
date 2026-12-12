package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/wyw-ai/loom-core/wire"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func store(t *testing.T) *Store {
	s, err := Open(t.Context(), ":memory:", "example")
	must(t, err)
	t.Cleanup(func() { s.DB.Close() })
	return s
}
func command() wire.Envelope {
	now := time.Now().UTC()
	deadline := now.Add(time.Minute)
	return wire.Envelope{V: 1, Kind: "command", Type: "example", SchemaVersion: 1, Realm: "local", From: "one", To: "two", MessageID: "first", RequestID: "op", CreatedAt: now, Deadline: &deadline, RoutingKey: "fixed", Payload: json.RawMessage(`{"key":"value"}`)}
}
func receipt(c wire.Envelope) wire.Envelope {
	return wire.Envelope{V: 1, Kind: "receipt", Type: c.Type, SchemaVersion: c.SchemaVersion, Realm: c.Realm, From: c.To, To: c.From, MessageID: "reply", RequestID: c.RequestID, CreatedAt: time.Now().UTC(), Seq: 1, Status: "succeeded", Payload: json.RawMessage(`{}`)}
}
func packet(e wire.Envelope) []byte {
	buf, err := json.Marshal(e)
	if err != nil {
		panic(err)
	}
	return buf
}
func collect(t *testing.T, ctx context.Context, s *Store, peer string) string {
	item, err := s.Next(ctx, peer)
	must(t, err)
	if _, err = s.Next(ctx, peer); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("concurrent send claim: %v", err)
	}
	forged := item
	forged.Claim = "other"
	if !errors.Is(s.Sent(ctx, forged), ErrStale) {
		t.Fatal("wrong outbox claim accepted")
	}
	must(t, s.Sent(ctx, item))
	return item.Data
}
func TestOwnershipAndReplay(t *testing.T) {
	s, ctx := store(t), t.Context()
	cmd := command()
	accept := func(e wire.Envelope) error { return s.Accept(ctx, e, packet(e), "user") }
	must(t, accept(cmd))
	must(t, accept(cmd))
	altered := cmd
	altered.Payload = json.RawMessage(`{"key":"changed"}`)
	if !errors.Is(accept(altered), ErrMessageChanged) {
		t.Fatal("message changed")
	}
	altered.MessageID = "new"
	if !errors.Is(accept(altered), ErrRequestChanged) {
		t.Fatal("request changed")
	}
	h, err := s.Acquire(ctx, Resource(cmd), "b", time.Minute)
	must(t, err)
	if _, err = s.Acquire(ctx, Resource(cmd), "c", time.Minute); !errors.Is(err, ErrBusy) {
		t.Fatal("double owner")
	}
	if _, err = s.Claim(ctx, "c", time.Minute); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("wrong handler")
	}
	first, err := s.Claim(ctx, "b", time.Minute)
	must(t, err)
	must(t, s.Release(ctx, h))
	next, err := s.Acquire(ctx, Resource(cmd), "c", time.Minute)
	must(t, err)
	if next.Generation <= h.Generation || !errors.Is(s.Renew(ctx, h, time.Minute), ErrStale) || !errors.Is(s.BeforeDispatch(ctx, first, h), ErrStale) {
		t.Fatal("stale ownership accepted")
	}
	must(t, s.Relinquish(ctx, first))
	w, err := s.Claim(ctx, "c", time.Minute)
	must(t, err)
	must(t, s.BeforeDispatch(ctx, w, next))
	must(t, s.Complete(ctx, w, receipt(cmd)))
	original := collect(t, ctx, s, cmd.From)
	cmd.MessageID = "retry"
	must(t, accept(cmd))
	if collect(t, ctx, s, cmd.From) != original {
		t.Fatal("replayed a different receipt")
	}
	if _, err = s.Claim(ctx, "c", time.Minute); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("re-executed")
	}
	rows, err := s.Requests(ctx, cmd.RequestID, 4)
	must(t, err)
	if len(rows) != 1 || rows[0].Receipt.Status != "succeeded" {
		t.Fatal("missing request trace")
	}
}
func TestCancellationAndUncertainDispatch(t *testing.T) {
	s, ctx := store(t), t.Context()
	cmd := command()
	must(t, s.Accept(ctx, cmd, packet(cmd), "u"))
	key := RequestKey(cmd, "u")
	_, requested, err := s.CheckRequest(ctx, key, true)
	if err != nil || !requested {
		t.Fatal("cancellation lost")
	}
	first, err := s.Claim(ctx, "b", time.Minute)
	must(t, err)
	h, err := s.Acquire(ctx, Resource(cmd), "b", time.Minute)
	must(t, err)
	if !errors.Is(s.BeforeDispatch(ctx, first, h), ErrStale) {
		t.Fatal("cancelled command dispatched")
	}
	cmd.MessageID, cmd.RequestID = "two", "other"
	must(t, s.Accept(ctx, cmd, packet(cmd), "u"))
	w, err := s.Claim(ctx, "b", time.Minute)
	must(t, err)
	must(t, s.BeforeDispatch(ctx, w, h))
	_, err = s.DB.ExecContext(ctx, "UPDATE loom_core_commands SET expires=0 WHERE id=$1", w.ID)
	must(t, err)
	retry, err := s.Claim(ctx, "c", time.Minute)
	must(t, err)
	if !retry.Uncertain || !errors.Is(s.BeforeDispatch(ctx, retry, h), ErrStale) || !errors.Is(s.Complete(ctx, w, receipt(cmd)), ErrStale) {
		t.Fatal("blindly replayed a possible side effect")
	}
}
func TestReceiptProgressAndRollback(t *testing.T) {
	s, ctx := store(t), t.Context()
	cmd := command()
	tx, err := s.DB.BeginTx(ctx, nil)
	must(t, err)
	must(t, s.Issue(ctx, tx, cmd))
	must(t, tx.Rollback())
	r := receipt(cmd)
	save := func(e wire.Envelope) error { return s.RecordReceipt(ctx, e, packet(e)) }
	if !errors.Is(save(r), ErrUnexpectedReceipt) {
		t.Fatal("rolled-back request visible")
	}
	tx, err = s.DB.BeginTx(ctx, nil)
	must(t, err)
	must(t, s.Issue(ctx, tx, cmd))
	must(t, tx.Commit())
	other := r
	other.From = "wrong"
	if !errors.Is(save(other), ErrUnexpectedReceipt) {
		t.Fatal("wrong source")
	}
	r.Status = "progress"
	must(t, save(r))
	if _, err = s.Response(ctx, cmd); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("progress treated as completion")
	}
	late := r
	r.Status, r.Seq, r.MessageID = "unknown", 2, "unknown"
	must(t, save(r))
	r.Status, r.Seq, r.MessageID = "succeeded", 3, "final"
	must(t, save(r))
	must(t, save(r))
	must(t, save(late))
	r.Status, r.Seq, r.MessageID = "failed", 4, "conflict"
	if !errors.Is(save(r), ErrUnexpectedReceipt) {
		t.Fatal("terminal overwritten")
	}
	last, err := s.Response(ctx, cmd)
	must(t, err)
	if last.Status != "succeeded" {
		t.Fatal("receipt regressed")
	}
}
