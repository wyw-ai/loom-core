package storage

import (
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestDeliveryLeaseFollowsOwnerWithoutReopeningDispatch(t *testing.T) {
	s, ctx := store(t), t.Context()
	cmd := command()
	must(t, s.Accept(ctx, cmd, packet(cmd), "user"))
	h, err := s.Acquire(ctx, Resource(cmd), "b", time.Minute)
	must(t, err)
	w, err := s.Claim(ctx, "b", time.Minute)
	must(t, err)
	must(t, s.BeforeDelivery(ctx, w, h, time.Minute))
	must(t, s.Release(ctx, h))
	next, err := s.Acquire(ctx, Resource(cmd), "c", time.Minute)
	must(t, err)
	if _, err := s.Claim(ctx, "c", time.Minute); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("live lease stolen")
	}
	_, err = s.DB.ExecContext(ctx, "UPDATE loom_core_commands SET expires=0 WHERE id=$1", w.ID)
	must(t, err)
	if _, err := s.Claim(ctx, "b", time.Minute); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("old owner reclaimed a repeatable delivery")
	}
	retry, err := s.Claim(ctx, "c", time.Minute)
	must(t, err)
	if !retry.Redelivery || retry.Uncertain || !errors.Is(s.BeforeDelivery(ctx, retry, h, time.Minute), ErrStale) ||
		!errors.Is(s.BeforeDispatch(ctx, retry, next), ErrStale) || !errors.Is(s.CompleteLocal(ctx, w, receipt(cmd)), ErrStale) {
		t.Fatal("stale owner, stale ack or non-repeatable dispatch accepted")
	}
	must(t, s.Relinquish(ctx, retry))
	retry, err = s.Claim(ctx, "c", time.Minute)
	must(t, err)
	if !retry.Redelivery {
		t.Fatal("lost unconfirmed status")
	}
	must(t, s.BeforeDelivery(ctx, retry, next, time.Minute))
	must(t, s.CompleteLocal(ctx, retry, receipt(cmd)))

	cmd.RequestID, cmd.MessageID = "action", "other"
	must(t, s.Accept(ctx, cmd, packet(cmd), "user"))
	w, err = s.Claim(ctx, "c", time.Minute)
	must(t, err)
	must(t, s.BeforeDispatch(ctx, w, next))
	if !errors.Is(s.BeforeDelivery(ctx, w, next, time.Minute), ErrStale) {
		t.Fatal("ordinary action reopened")
	}
}
