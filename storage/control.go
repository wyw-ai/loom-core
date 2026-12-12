package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/wyw-ai/loom-core/wire"
)

// TryClaim takes only an unclaimed, untargeted command. The host may use it
// for control traffic even while all normal executors await long-running calls.
func (s *Store) TryClaim(ctx context.Context, key string, ttl time.Duration) (Work, error) {
	w := Work{Claim: randomID(), ID: key}
	q := "UPDATE loom_core_commands SET claim=$1,expires=" + s.now + "+$2,stage='claimed' WHERE ns=$3 AND id=$4 AND resource='' AND stage='pending' RETURNING principal,envelope"
	var raw string
	if err := s.DB.QueryRowContext(ctx, q, w.Claim, ttl.Milliseconds(), s.Namespace, key).Scan(&w.Principal, &raw); err != nil {
		return w, err
	}
	return w, json.Unmarshal([]byte(raw), &w.Command)
}

// CheckRequest reads a scoped request and optionally records cancellation
// intent. This never manufactures an outcome for an external operation.
func (s *Store) CheckRequest(ctx context.Context, key string, cancel bool) (string, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()
	var stage, reply string
	q := "SELECT stage,reply FROM loom_core_commands WHERE ns=$1 AND id=$2"
	if cancel && s.Postgres() {
		q += " FOR UPDATE"
	}
	if err = tx.QueryRowContext(ctx, q, s.Namespace, key).Scan(&stage, &reply); err != nil {
		return "", false, err
	}
	if reply != "" {
		var r wire.Envelope
		if err = json.Unmarshal([]byte(reply), &r); err != nil {
			return "", false, err
		}
		stage = r.Status
	} else if cancel {
		if _, err = tx.ExecContext(ctx, "INSERT INTO loom_core_cancellation(ns,id) VALUES($1,$2) ON CONFLICT DO NOTHING", s.Namespace, key); err != nil {
			return "", false, err
		}
	}
	requested, err := s.cancelled(ctx, tx, key)
	if err != nil {
		return "", false, err
	}
	return stage, requested, tx.Commit()
}

type queryRow interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) cancelled(ctx context.Context, q queryRow, key string) (bool, error) {
	var result bool
	err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM loom_core_cancellation WHERE ns=$1 AND id=$2)", s.Namespace, key).Scan(&result)
	return result, err
}
func (s *Store) Cancelled(ctx context.Context, key string) (bool, error) {
	return s.cancelled(ctx, s.DB, key)
}
