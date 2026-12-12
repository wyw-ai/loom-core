package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/wyw-ai/loom-core/wire"
)

// A request ID alone is not unique: separate callers can reuse it. Keep the
// index keyed by a scoped slot; never return a first match as an authorization.
func (s *Store) indexRequest(ctx context.Context, tx *sql.Tx, e wire.Envelope, flow, slot string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO loom_core_trace(ns,request_id,flow,slot,created_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", s.Namespace, e.RequestID, flow, slot, e.CreatedAt.UnixMilli())
	return err
}

// RequestRecord is restricted to a trusted host. The host is responsible for
// redacting command arguments and private receipt payloads before presentation.
type RequestRecord struct {
	Direction string
	Stage     string
	Command   wire.Envelope  `json:"-"`
	Receipt   *wire.Envelope `json:"-"`
}

func (s *Store) Requests(ctx context.Context, requestID string, limit int) ([]RequestRecord, error) {
	if limit < 1 || limit > 500 {
		return nil, fmt.Errorf("invalid trace limit")
	}
	q := `SELECT t.flow, COALESCE(c.stage, NULLIF(o.status,''),'pending'), COALESCE(c.envelope,o.command), COALESCE(c.reply,o.response)
          FROM loom_core_trace t
          LEFT JOIN loom_core_commands c ON t.flow='inbound' AND c.ns=t.ns AND c.id=t.slot
          LEFT JOIN loom_core_requests o ON t.flow='outbound' AND o.ns=t.ns AND o.id=t.slot
          WHERE t.ns=$1`
	args := []any{s.Namespace}
	if requestID != "" {
		q += " AND t.request_id=$2"
		args = append(args, requestID)
	}
	args = append(args, limit)
	q += fmt.Sprintf(" ORDER BY t.created_at DESC,t.slot DESC LIMIT $%d", len(args))
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []RequestRecord
	for rows.Next() {
		var rec RequestRecord
		var cmd, receipt string
		if err = rows.Scan(&rec.Direction, &rec.Stage, &cmd, &receipt); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(cmd), &rec.Command); err != nil {
			return nil, err
		}
		if receipt != "" {
			if err = json.Unmarshal([]byte(receipt), &rec.Receipt); err != nil {
				return nil, err
			}
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}
