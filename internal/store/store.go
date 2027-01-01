// Package store is the Postgres persistence layer for one shard: the urls
// table, the short_code range allocator and the click_events table.
//
// Each of the three Postgres instances runs the same schema. Which shard holds
// a given URL is decided by the consistent hash ring in internal/hashing, never
// by modulo arithmetic.
package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/pg"
)

// Sentinel errors returned by Shard methods.
var (
	// ErrNotFound means no row with the requested code exists on this shard.
	ErrNotFound = errors.New("store: url not found")
	// ErrCodeExists means the code/alias already exists (unique violation 23505).
	ErrCodeExists = errors.New("store: code already exists")
)

// AllocatorName is the single row in id_allocator that hands out short-code ids.
const AllocatorName = "short_code"

// clickInsertChunk bounds the number of rows in one multi-row INSERT so the
// statement size and parameter count stay modest.
const clickInsertChunk = 250

// URL is one row of the urls table.
type URL struct {
	Code        string
	LongURL     string
	CreatedAt   time.Time
	ExpiresAt   *time.Time
	Disabled    bool
	CustomAlias bool
}

// Shard is a handle to one Postgres shard. It is safe for concurrent use.
type Shard struct {
	id string
	db *pg.DB
}

// NewShard wraps an open pg.DB with a shard ID (for example "shard-0").
func NewShard(id string, db *pg.DB) (*Shard, error) {
	if id == "" {
		return nil, errors.New("store: empty shard id")
	}
	if db == nil {
		return nil, errors.New("store: nil pg.DB")
	}
	return &Shard{id: id, db: db}, nil
}

// ID returns the shard identifier used as the consistent hash ring node.
func (s *Shard) ID() string { return s.id }

// Ping checks that the shard is reachable.
func (s *Shard) Ping(ctx context.Context) error { return s.db.Ping(ctx) }

// schemaStatements is executed idempotently at API startup on every shard, so
// the stack works even if a Postgres data volume already existed before a new
// migration was added. Each element is a single statement (simple protocol).
var schemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS urls (
		code TEXT PRIMARY KEY,
		long_url TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		expires_at TIMESTAMPTZ NULL,
		disabled BOOLEAN NOT NULL DEFAULT FALSE,
		custom_alias BOOLEAN NOT NULL DEFAULT FALSE
	)`,
	`CREATE INDEX IF NOT EXISTS urls_expires_at_idx ON urls (expires_at) WHERE expires_at IS NOT NULL`,
	`CREATE TABLE IF NOT EXISTS id_allocator (
		name TEXT PRIMARY KEY,
		next_id BIGINT NOT NULL
	)`,
	`INSERT INTO id_allocator (name, next_id) VALUES ('short_code', 0) ON CONFLICT (name) DO NOTHING`,
	`CREATE TABLE IF NOT EXISTS click_events (
		id BIGSERIAL PRIMARY KEY,
		code TEXT NOT NULL,
		clicked_at TIMESTAMPTZ NOT NULL,
		referrer TEXT NOT NULL DEFAULT '',
		user_agent TEXT NOT NULL DEFAULT '',
		ip_hash TEXT NOT NULL DEFAULT ''
	)`,
	`CREATE INDEX IF NOT EXISTS click_events_code_clicked_at_idx ON click_events (code, clicked_at)`,
}

// EnsureSchema creates the shard's tables and seed rows if they do not exist.
func (s *Shard) EnsureSchema(ctx context.Context) error {
	for i, stmt := range schemaStatements {
		if _, err := s.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("store: shard %s: schema statement %d: %w", s.id, i+1, err)
		}
	}
	return nil
}

// InsertURL inserts a new URL row. It returns ErrCodeExists when the primary
// key already exists, which lets callers reject duplicate custom aliases.
func (s *Shard) InsertURL(ctx context.Context, u URL) error {
	var expires any
	if u.ExpiresAt != nil {
		expires = u.ExpiresAt.UTC()
	}
	_, err := s.db.Exec(ctx,
		`INSERT INTO urls (code, long_url, expires_at, custom_alias) VALUES ($1, $2, $3, $4)`,
		u.Code, u.LongURL, expires, u.CustomAlias,
	)
	if err != nil {
		if pg.IsUniqueViolation(err) {
			return ErrCodeExists
		}
		return fmt.Errorf("store: shard %s: insert url: %w", s.id, err)
	}
	return nil
}

// GetURL loads one URL row by code. It returns ErrNotFound when no row exists.
// Disabled and expired rows are returned as-is; the service decides how to
// treat them so the rules live in one place.
func (s *Shard) GetURL(ctx context.Context, code string) (*URL, error) {
	// Epoch seconds are selected instead of raw timestamptz text so the result
	// parses identically regardless of the server's DateStyle/TimeZone output.
	row, err := s.db.QueryRow(ctx,
		`SELECT code, long_url,
		        EXTRACT(EPOCH FROM created_at)::bigint,
		        EXTRACT(EPOCH FROM expires_at)::bigint,
		        disabled, custom_alias
		   FROM urls WHERE code = $1`,
		code,
	)
	if err != nil {
		if errors.Is(err, pg.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: shard %s: get url: %w", s.id, err)
	}
	if len(row) != 6 {
		return nil, fmt.Errorf("store: shard %s: get url: expected 6 columns, got %d", s.id, len(row))
	}
	u := &URL{}
	if u.Code, err = stringValue(row[0]); err != nil {
		return nil, fmt.Errorf("store: shard %s: get url code: %w", s.id, err)
	}
	if u.LongURL, err = stringValue(row[1]); err != nil {
		return nil, fmt.Errorf("store: shard %s: get url long_url: %w", s.id, err)
	}
	created, err := intValue(row[2])
	if err != nil {
		return nil, fmt.Errorf("store: shard %s: get url created_at: %w", s.id, err)
	}
	u.CreatedAt = time.Unix(created, 0).UTC()
	if row[3] != nil {
		exp, err := intValue(row[3])
		if err != nil {
			return nil, fmt.Errorf("store: shard %s: get url expires_at: %w", s.id, err)
		}
		t := time.Unix(exp, 0).UTC()
		u.ExpiresAt = &t
	}
	if u.Disabled, err = boolValue(row[4]); err != nil {
		return nil, fmt.Errorf("store: shard %s: get url disabled: %w", s.id, err)
	}
	if u.CustomAlias, err = boolValue(row[5]); err != nil {
		return nil, fmt.Errorf("store: shard %s: get url custom_alias: %w", s.id, err)
	}
	return u, nil
}

// DisableURL marks the row disabled. It reports whether the row exists: an
// UPDATE that matches the primary key reports one affected row even if the row
// was already disabled, which makes repeated takedown requests idempotent.
func (s *Shard) DisableURL(ctx context.Context, code string) (bool, error) {
	rows, err := s.db.Exec(ctx, `UPDATE urls SET disabled = TRUE WHERE code = $1`, code)
	if err != nil {
		return false, fmt.Errorf("store: shard %s: disable url: %w", s.id, err)
	}
	return rows > 0, nil
}

// NextRange atomically reserves size consecutive ids from the short_code
// allocator row and returns the first id of the reserved range. It implements
// base62.RangeSource. Callers use it on the allocator shard only.
//
// The UPDATE ... RETURNING statement is a single atomic statement, so
// concurrent API replicas can never receive overlapping ranges.
func (s *Shard) NextRange(ctx context.Context, size int64) (int64, error) {
	if size < 1 {
		return 0, errors.New("store: range size must be >= 1")
	}
	row, err := s.db.QueryRow(ctx,
		`UPDATE id_allocator
		    SET next_id = next_id + $2
		  WHERE name = $1
		  RETURNING (next_id - $2)`,
		AllocatorName, size,
	)
	if err != nil {
		if errors.Is(err, pg.ErrNoRows) {
			return 0, fmt.Errorf("store: shard %s: allocator row %q missing (schema not initialised?)", s.id, AllocatorName)
		}
		return 0, fmt.Errorf("store: shard %s: allocate id range: %w", s.id, err)
	}
	if len(row) != 1 {
		return 0, fmt.Errorf("store: shard %s: allocate id range: expected 1 column, got %d", s.id, len(row))
	}
	start, err := intValue(row[0])
	if err != nil {
		return 0, fmt.Errorf("store: shard %s: allocate id range: %w", s.id, err)
	}
	if start < 0 {
		return 0, fmt.Errorf("store: shard %s: allocator returned negative start id %d", s.id, start)
	}
	return start, nil
}

// InsertClicks batch-inserts click events into this shard's click_events table.
// Large batches are split into chunks of clickInsertChunk rows. It implements
// analytics.ShardWriter.
func (s *Shard) InsertClicks(ctx context.Context, events []analytics.Event) error {
	if len(events) == 0 {
		return nil
	}
	for start := 0; start < len(events); start += clickInsertChunk {
		end := start + clickInsertChunk
		if end > len(events) {
			end = len(events)
		}
		chunk := events[start:end]
		var query strings.Builder
		query.WriteString(`INSERT INTO click_events (code, clicked_at, referrer, user_agent, ip_hash) VALUES `)
		args := make([]any, 0, len(chunk)*5)
		for i, ev := range chunk {
			if i > 0 {
				query.WriteByte(',')
			}
			n := len(args)
			fmt.Fprintf(&query, "($%d,$%d,$%d,$%d,$%d)", n+1, n+2, n+3, n+4, n+5)
			clickedAt := ev.ClickedAt
			if clickedAt.IsZero() {
				clickedAt = time.Now()
			}
			args = append(args, ev.Code, clickedAt.UTC(), ev.Referrer, ev.UserAgent, ev.IPHash)
		}
		if _, err := s.db.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("store: shard %s: insert click events (%d rows): %w", s.id, len(chunk), err)
		}
	}
	return nil
}

func stringValue(v any) (string, error) {
	if v == nil {
		return "", errors.New("unexpected NULL")
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("unexpected value type %T", v)
	}
	return s, nil
}

func intValue(v any) (int64, error) {
	s, err := stringValue(v)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", s)
	}
	return n, nil
}

func boolValue(v any) (bool, error) {
	s, err := stringValue(v)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "1":
		return true, nil
	case "f", "false", "0":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean %q", s)
	}
}
