package pg_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"shortener/internal/pg"
)

// liveDSN returns the DSN for live Postgres tests, or skips the test. The tests
// never run unless TEST_POSTGRES_DSN is set explicitly, so `go test ./...`
// stays hermetic on machines without a database.
func liveDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; skipping live Postgres test")
	}
	return dsn
}

func newLiveDB(t *testing.T, maxOpen int) *pg.DB {
	t.Helper()
	db, err := pg.New(pg.Config{DSN: liveDSN(t), MaxOpenConns: maxOpen, ConnectTimeout: 3 * time.Second, OpTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("pg.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestLivePingAndSimpleQueries(t *testing.T) {
	db := newLiveDB(t, 4)
	ctx := context.Background()
	if err := db.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	cols, rows, err := db.Query(ctx, "SELECT $1::text AS a, $2::int AS b, $3::boolean AS c, $4::text AS d, NULL::text AS e", "hello", 42, true, "it's")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if got := strings.Join(cols, ","); got != "a,b,c,d,e" {
		t.Fatalf("columns = %q; want a,b,c,d,e", got)
	}
	if len(rows) != 1 || len(rows[0]) != 5 {
		t.Fatalf("rows = %#v; want one row of 5 values", rows)
	}
	want := []any{"hello", "42", "t", "it's", nil}
	for i := range want {
		if rows[0][i] != want[i] {
			t.Errorf("col %d = %#v; want %#v", i, rows[0][i], want[i])
		}
	}
}

func TestLiveTransactionsAndErrors(t *testing.T) {
	db := newLiveDB(t, 2)
	ctx := context.Background()

	// Multi-statement simple query in one implicit transaction.
	if _, err := db.Exec(ctx, `CREATE TEMP TABLE live_tx (id INT PRIMARY KEY, note TEXT); INSERT INTO live_tx VALUES (1, 'one'), (2, 'two')`); err != nil {
		t.Fatalf("multi-statement Exec: %v", err)
	}
	// The temp table lives on the connection; a pooled connection reuse makes
	// it visible when the pool has a single slot.
	single := newLiveDB(t, 1)
	if _, err := single.Exec(ctx, `CREATE TEMP TABLE live_single (id INT PRIMARY KEY, note TEXT)`); err != nil {
		t.Fatalf("create temp: %v", err)
	}
	if _, err := single.Exec(ctx, `INSERT INTO live_single VALUES ($1, $2), ($3, $4)`, 1, "a'b\\c", 2, "two"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	_, rows, err := single.Query(ctx, `SELECT id, note FROM live_single ORDER BY id`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	if len(rows) != 2 || rows[0][1] != "a'b\\c" || rows[1][1] != "two" {
		t.Fatalf("rows = %#v", rows)
	}

	// Unique violation is reported as a structured *pg.Error with code 23505.
	_, err = single.Exec(ctx, `INSERT INTO live_single VALUES ($1, $2)`, 1, "dup")
	if err == nil {
		t.Fatal("duplicate insert succeeded; want unique violation")
	}
	if !pg.IsUniqueViolation(err) {
		t.Fatalf("IsUniqueViolation(%v) = false; want true", err)
	}
	var pgErr *pg.Error
	if !errors.As(err, &pgErr) {
		t.Fatalf("error %T is not *pg.Error", err)
	}
	if pgErr.Code != "23505" {
		t.Errorf("SQLSTATE = %q; want 23505", pgErr.Code)
	}

	// Errors do not poison the connection: the next query on the same pool works.
	if _, err := single.QueryRow(ctx, `SELECT note FROM live_single WHERE id = $1`, 2); err != nil {
		t.Fatalf("select after error: %v", err)
	}

	// QueryRow returns ErrNoRows for an empty result.
	if _, err := single.QueryRow(ctx, `SELECT note FROM live_single WHERE id = $1`, 999); !errors.Is(err, pg.ErrNoRows) {
		t.Fatalf("QueryRow empty = %v; want pg.ErrNoRows", err)
	}

	// A syntax error is a structured server error, not a connection failure.
	if _, err := single.Exec(ctx, `SELEC broken`); err == nil {
		t.Fatal("syntax error succeeded")
	} else if !errors.As(err, &pgErr) || pgErr.Code != "42601" {
		t.Fatalf("syntax error = %v; want *pg.Error with code 42601", err)
	}
	// The connection is still usable afterwards.
	if err := single.Ping(ctx); err != nil {
		t.Fatalf("Ping after syntax error: %v", err)
	}
}

func TestLiveConcurrentPoolUse(t *testing.T) {
	const workers, perWorker = 24, 15
	db := newLiveDB(t, 6)
	ctx := context.Background()

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				row, err := db.QueryRow(ctx, `SELECT $1::int + $2::int, pg_backend_pid()::text`, w, i)
				if err != nil {
					errs <- fmt.Errorf("worker %d iter %d: %w", w, i, err)
					return
				}
				if row[0] != fmt.Sprint(w+i) {
					errs <- fmt.Errorf("worker %d iter %d: got %v want %d", w, i, row[0], w+i)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	idle, open, maxOpen := db.Stats()
	if maxOpen != 6 {
		t.Errorf("maxOpen = %d; want 6", maxOpen)
	}
	if open > 6 || open < 1 {
		t.Errorf("open = %d; want between 1 and 6", open)
	}
	if idle > 6 {
		t.Errorf("idle = %d; want <= 6", idle)
	}
}

func TestLiveContextTimeoutClosesConnection(t *testing.T) {
	db := newLiveDB(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := db.Query(ctx, `SELECT pg_sleep(2)`)
	if err == nil {
		t.Fatal("pg_sleep returned nil error under a 40ms deadline")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("canceled query took %v; want well under 1s", elapsed)
	}
	// The canceled connection must not be reused in a broken state.
	if err := db.Ping(context.Background()); err != nil {
		t.Fatalf("Ping after cancellation: %v", err)
	}
}

func TestLiveBadDSNFailsFast(t *testing.T) {
	db, err := pg.New(pg.Config{DSN: "postgres://shortener:wrong@127.0.0.1:1/nope", ConnectTimeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("pg.New (should be lazy): %v", err)
	}
	defer db.Close()
	start := time.Now()
	err = db.Ping(context.Background())
	if err == nil {
		t.Fatal("Ping to a closed port succeeded")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Ping took %v; want fail fast", elapsed)
	}
}
