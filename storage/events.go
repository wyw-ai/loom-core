package storage

import (
	"context"
	"database/sql"
	"errors"

	"github.com/wyw-ai/loom-core/wire"
)

// RememberMessage binds the authenticated sender and original bytes in the
// local transaction. A fact's event identity is checked separately.
func (s *Store) RememberMessage(ctx context.Context, tx *sql.Tx, e wire.Envelope, raw []byte) error {
	if e.Validate() != nil {
		return errors.New("invalid message")
	}
	return s.remember(ctx, tx, e, raw)
}

// RememberEvent deduplicates an event independently of delivery attempts.
// Enqueue dependent work using this same transaction. If anything fails,
// roll back so a retry will find neither a receipt nor partial deliveries.
func (s *Store) RememberEvent(ctx context.Context, tx *sql.Tx, subscription, id string, payload []byte) (bool, error) {
	if subscription == "" || id == "" || len(payload) == 0 {
		return false, errors.New("invalid event")
	}
	r, err := tx.ExecContext(ctx, "INSERT INTO loom_core_events(ns,sub,id,payload) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", s.Namespace, subscription, id, string(payload))
	if err != nil {
		return false, err
	}
	n, err := r.RowsAffected()
	if err != nil || n == 1 {
		return n == 1, err
	}
	var prev string
	if err = tx.QueryRowContext(ctx, "SELECT payload FROM loom_core_events WHERE ns=$1 AND sub=$2 AND id=$3", s.Namespace, subscription, id).Scan(&prev); err != nil {
		return false, err
	}
	if prev != string(payload) {
		return false, ErrMessageChanged
	}
	return false, nil
}
