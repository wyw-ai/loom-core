// Package storage keeps authoritative local state for a logical deployment.
// Nothing in this package resolves a host's resources or interprets payloads.
package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

type Store struct {
	DB        *sql.DB
	Namespace string
	dialect   string
	now       string
}

func (s *Store) Postgres() bool { return s.dialect == "pgx" || s.dialect == "postgres" }

// Open accepts a SQLite file path or PostgreSQL connection URL. SQLite is
// serialized within this process; PostgreSQL can be shared by many instances.
func Open(ctx context.Context, address, ns string) (*Store, error) {
	driver := "sqlite"
	if strings.HasPrefix(address, "postgres://") || strings.HasPrefix(address, "postgresql://") {
		driver = "pgx"
	}
	if address == "" {
		return nil, errors.New("missing storage address")
	}
	db, err := sql.Open(driver, address)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		db.SetMaxOpenConns(1)
		if _, err = db.ExecContext(ctx, "PRAGMA busy_timeout=5000"); err != nil {
			db.Close()
			return nil, err
		}
	}
	store, err := Attach(ctx, db, driver, ns)
	if err != nil {
		db.Close()
		return nil, err
	}
	return store, nil
}

// Attach uses the caller's connection pool. Migrations are coordinated by
// the database; adding a namespace must not reset another namespace.
func Attach(ctx context.Context, db *sql.DB, driver, ns string) (*Store, error) {
	if db == nil || strings.TrimSpace(ns) == "" {
		return nil, errors.New("database and namespace required")
	}
	s := &Store{DB: db, Namespace: ns, dialect: driver}
	switch driver {
	case "pgx", "postgres":
		s.now = "CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)"
	case "sqlite":
		s.now = "CAST(unixepoch('subsec')*1000 AS INTEGER)"
	default:
		return nil, errors.New("unsupported storage driver")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if driver != "sqlite" {
		if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(703243594619)"); err != nil {
			return nil, err
		}
	}
	for _, q := range tables {
		if _, err = tx.ExecContext(ctx, q); err != nil {
			return nil, fmt.Errorf("core migration: %w", err)
		}
	}
	var version int
	if _, err = tx.ExecContext(ctx, "INSERT INTO loom_core_schema (ns,version) VALUES ($1,1) ON CONFLICT DO NOTHING", ns); err != nil {
		return nil, err
	}
	if err = tx.QueryRowContext(ctx, "SELECT version FROM loom_core_schema WHERE ns=$1", ns).Scan(&version); err != nil {
		return nil, err
	}
	if version != 1 {
		return nil, fmt.Errorf("unsupported core schema %d", version)
	}
	return s, tx.Commit()
}

var tables = []string{
	"CREATE TABLE IF NOT EXISTS loom_core_cancellation(ns TEXT NOT NULL,id TEXT NOT NULL,PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_trace(ns TEXT NOT NULL,request_id TEXT NOT NULL,flow TEXT NOT NULL,slot TEXT NOT NULL,created_at BIGINT NOT NULL,PRIMARY KEY(ns,request_id,flow,slot))",
	"CREATE INDEX IF NOT EXISTS loom_core_recent ON loom_core_trace(ns,created_at,slot)",
	"CREATE TABLE IF NOT EXISTS loom_core_requests(ns TEXT NOT NULL,id TEXT NOT NULL,fingerprint TEXT NOT NULL,command TEXT NOT NULL,seq BIGINT NOT NULL DEFAULT 0,status TEXT NOT NULL DEFAULT '',response TEXT NOT NULL DEFAULT '',PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_schema(ns TEXT PRIMARY KEY,version INTEGER NOT NULL)",
	"CREATE TABLE IF NOT EXISTS loom_core_owners(ns TEXT NOT NULL,resource TEXT NOT NULL,instance TEXT NOT NULL,generation BIGINT NOT NULL,expires BIGINT NOT NULL,PRIMARY KEY(ns,resource))",
	"CREATE TABLE IF NOT EXISTS loom_core_inbox(ns TEXT NOT NULL,id TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_rejections(ns TEXT NOT NULL,id TEXT NOT NULL,reason TEXT NOT NULL,PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_commands(ns TEXT NOT NULL,id TEXT NOT NULL,fingerprint TEXT NOT NULL,resource TEXT NOT NULL,source TEXT NOT NULL,principal TEXT NOT NULL,envelope TEXT NOT NULL,deadline BIGINT NOT NULL,stage TEXT NOT NULL,claim TEXT NOT NULL DEFAULT '',expires BIGINT NOT NULL DEFAULT 0,reply TEXT NOT NULL DEFAULT '',PRIMARY KEY(ns,id))",
	"CREATE INDEX IF NOT EXISTS loom_core_ready ON loom_core_commands(ns,stage,expires,deadline)",
	"CREATE TABLE IF NOT EXISTS loom_core_outbox(ns TEXT NOT NULL,id TEXT NOT NULL,destination TEXT NOT NULL,envelope TEXT NOT NULL,PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_sending(ns TEXT NOT NULL,id TEXT NOT NULL,claim TEXT NOT NULL,expires BIGINT NOT NULL,PRIMARY KEY(ns,id))",
	"CREATE TABLE IF NOT EXISTS loom_core_events(ns TEXT NOT NULL,sub TEXT NOT NULL,id TEXT NOT NULL,payload TEXT NOT NULL,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(ns,sub,id))",
}

func Digest(parts ...string) string {
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type Ownership struct {
	Resource   string
	Instance   string
	Generation int64
}

var ErrBusy = errors.New("resource is currently owned")
var ErrStale = errors.New("stale resource ownership or work claim")

func (s *Store) Acquire(ctx context.Context, resource, instance string, ttl time.Duration) (Ownership, error) {
	h := Ownership{Resource: resource, Instance: instance}
	if resource == "" || instance == "" || ttl.Milliseconds() <= 0 {
		return h, errors.New("invalid ownership")
	}
	q := "INSERT INTO loom_core_owners(ns,resource,instance,generation,expires) VALUES($1,$2,$3,1," + s.now + "+$4) ON CONFLICT(ns,resource) DO UPDATE SET instance=excluded.instance,generation=loom_core_owners.generation+1,expires=excluded.expires WHERE loom_core_owners.expires<=" + s.now + " RETURNING generation"
	err := s.DB.QueryRowContext(ctx, q, s.Namespace, resource, instance, ttl.Milliseconds()).Scan(&h.Generation)
	if err == sql.ErrNoRows {
		err = ErrBusy
	}
	return h, err
}
func one(r sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrStale
	}
	return nil
}
func (s *Store) Renew(ctx context.Context, h Ownership, ttl time.Duration) error {
	// Put positional placeholders in ascending first-use order for SQLite.
	q := "UPDATE loom_core_owners SET expires=" + s.now + "+$1 WHERE ns=$2 AND resource=$3 AND instance=$4 AND generation=$5 AND expires>" + s.now
	return one(s.DB.ExecContext(ctx, q, ttl.Milliseconds(), s.Namespace, h.Resource, h.Instance, h.Generation))
}
func (s *Store) Release(ctx context.Context, h Ownership) error {
	return one(s.DB.ExecContext(ctx, "UPDATE loom_core_owners SET expires=0 WHERE ns=$1 AND resource=$2 AND instance=$3 AND generation=$4", s.Namespace, h.Resource, h.Instance, h.Generation))
}
func (s *Store) Current(ctx context.Context, h Ownership) bool {
	var one int
	return s.DB.QueryRowContext(ctx, "SELECT 1 FROM loom_core_owners WHERE ns=$1 AND resource=$2 AND instance=$3 AND generation=$4 AND expires>"+s.now, s.Namespace, h.Resource, h.Instance, h.Generation).Scan(&one) == nil
}

// CheckOwner fences an inbound fact against the transaction recording it.
func (s *Store) CheckOwner(ctx context.Context, tx *sql.Tx, h Ownership) error {
	q := "SELECT 1 FROM loom_core_owners WHERE ns=$1 AND resource=$2 AND instance=$3 AND generation=$4 AND expires>" + s.now
	if s.Postgres() {
		q += " FOR SHARE"
	}
	var one int
	err := tx.QueryRowContext(ctx, q, s.Namespace, h.Resource, h.Instance, h.Generation).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStale
	}
	return err
}
func (s *Store) Quarantine(ctx context.Context, id, reason string) error {
	_, err := s.DB.ExecContext(ctx, "INSERT INTO loom_core_rejections(ns,id,reason) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING", s.Namespace, id, reason)
	return err
}
