package store_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/pg"
	"shortener/internal/store"
)

// liveShard connects to the Postgres instance named by TEST_POSTGRES_DSN and
// resets the tables. Like internal/pg's live tests it is skipped unless the
// variable is set, so `go test ./...` stays hermetic without a database.
func liveShard(t *testing.T) (*store.Shard, *pg.DB) {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; skipping live store test")
	}
	db, err := pg.New(pg.Config{DSN: dsn, MaxOpenConns: 8, ConnectTimeout: 3 * time.Second, OpTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("pg.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	shard, err := store.NewShard("shard-0", db)
	if err != nil {
		t.Fatalf("NewShard: %v", err)
	}
	ctx := context.Background()
	if err := shard.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	reset := func() {
		for _, stmt := range []string{
			`TRUNCATE urls, click_events`,
			`UPDATE id_allocator SET next_id = 0 WHERE name = 'short_code'`,
		} {
			if _, err := db.Exec(ctx, stmt); err != nil {
				t.Fatalf("reset (%s): %v", stmt, err)
			}
		}
	}
	reset()
	t.Cleanup(reset)
	return shard, db
}

func TestLiveEnsureSchemaIsIdempotent(t *testing.T) {
	shard, _ := liveShard(t)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := shard.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema run %d: %v", i+1, err)
		}
	}
	if err := shard.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if shard.ID() != "shard-0" {
		t.Errorf("ID = %q", shard.ID())
	}
}

func TestLiveURLRoundTrip(t *testing.T) {
	shard, _ := liveShard(t)
	ctx := context.Background()

	exp := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
	in := store.URL{Code: "abc1234", LongURL: "https://example.com/a b?x=1&y='z'", ExpiresAt: &exp, CustomAlias: false}
	if err := shard.InsertURL(ctx, in); err != nil {
		t.Fatalf("InsertURL: %v", err)
	}
	got, err := shard.GetURL(ctx, "abc1234")
	if err != nil {
		t.Fatalf("GetURL: %v", err)
	}
	if got.Code != in.Code || got.LongURL != in.LongURL {
		t.Errorf("row = %+v; want code/long_url from %+v", got, in)
	}
	if got.Disabled || got.CustomAlias {
		t.Errorf("flags = disabled %v custom_alias %v; want false/false", got.Disabled, got.CustomAlias)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(exp) {
		t.Errorf("ExpiresAt = %v; want %v", got.ExpiresAt, exp)
	}
	if got.CreatedAt.IsZero() || time.Since(got.CreatedAt) > time.Minute || time.Until(got.CreatedAt) > time.Minute {
		t.Errorf("CreatedAt = %v; want close to now", got.CreatedAt)
	}

	// Row without expiry and with custom_alias=true.
	if err := shard.InsertURL(ctx, store.URL{Code: "promo-2027", LongURL: "https://example.com/promo", CustomAlias: true}); err != nil {
		t.Fatalf("InsertURL alias: %v", err)
	}
	got, err = shard.GetURL(ctx, "promo-2027")
	if err != nil {
		t.Fatalf("GetURL alias: %v", err)
	}
	if got.ExpiresAt != nil || !got.CustomAlias {
		t.Errorf("alias row = %+v; want nil expiry and custom_alias=true", got)
	}

	// Duplicate primary key is reported as ErrCodeExists (for 409 handling).
	err = shard.InsertURL(ctx, store.URL{Code: "abc1234", LongURL: "https://example.com/other"})
	if !errors.Is(err, store.ErrCodeExists) {
		t.Fatalf("duplicate insert error = %v; want store.ErrCodeExists", err)
	}
	// Missing code is ErrNotFound.
	if _, err := shard.GetURL(ctx, "nosuch1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetURL(missing) error = %v; want store.ErrNotFound", err)
	}
}

func TestLiveDisableURLIsIdempotent(t *testing.T) {
	shard, _ := liveShard(t)
	ctx := context.Background()
	if err := shard.InsertURL(ctx, store.URL{Code: "disabl1", LongURL: "https://example.com/x"}); err != nil {
		t.Fatal(err)
	}
	exists, err := shard.DisableURL(ctx, "disabl1")
	if err != nil || !exists {
		t.Fatalf("DisableURL = %v, %v; want true, nil", exists, err)
	}
	got, err := shard.GetURL(ctx, "disabl1")
	if err != nil {
		t.Fatal(err)
	}
	if !got.Disabled {
		t.Fatal("row not disabled after DisableURL")
	}
	// Second disable reports the row still exists so DELETE stays idempotent.
	exists, err = shard.DisableURL(ctx, "disabl1")
	if err != nil || !exists {
		t.Fatalf("second DisableURL = %v, %v; want true, nil", exists, err)
	}
	// Unknown code reports exists=false.
	exists, err = shard.DisableURL(ctx, "nosuch1")
	if err != nil || exists {
		t.Fatalf("DisableURL(missing) = %v, %v; want false, nil", exists, err)
	}
}

func TestLiveNextRangeIsAtomicUnderConcurrency(t *testing.T) {
	shard, _ := liveShard(t)
	ctx := context.Background()

	const workers, perWorker, size = 16, 25, int64(10)
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := make(map[int64]string, workers*perWorker)
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				start, err := shard.NextRange(ctx, size)
				if err != nil {
					errs <- fmt.Errorf("worker %d iter %d: %w", w, i, err)
					return
				}
				if start%size != 0 {
					errs <- fmt.Errorf("range start %d is not a multiple of %d", start, size)
					return
				}
				mu.Lock()
				if prev, dup := seen[start]; dup {
					errs <- fmt.Errorf("range start %d handed out twice (%s and worker %d)", start, prev, w)
					mu.Unlock()
					return
				}
				seen[start] = fmt.Sprintf("worker %d", w)
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	total := workers * perWorker
	if len(seen) != total {
		t.Fatalf("distinct ranges = %d; want %d", len(seen), total)
	}
	starts := make([]int64, 0, len(seen))
	for s := range seen {
		starts = append(starts, s)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	for i, s := range starts {
		if want := int64(i) * size; s != want {
			t.Fatalf("starts[%d] = %d; want %d (ranges must be contiguous and never reused)", i, s, want)
		}
	}
	if _, err := shard.NextRange(ctx, 0); err == nil {
		t.Error("NextRange(0) succeeded; want error")
	}
}

func TestLiveInsertClicksChunksLargeBatches(t *testing.T) {
	shard, db := liveShard(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)

	// 600 events > clickInsertChunk (250): spans three chunks.
	events := make([]analytics.Event, 0, 600)
	for i := 0; i < 600; i++ {
		events = append(events, analytics.Event{
			Code:      fmt.Sprintf("code%03d", i%7),
			ClickedAt: base.Add(time.Duration(i) * time.Second),
			Referrer:  "https://ref.example/x",
			UserAgent: fmt.Sprintf("agent/%d", i),
			IPHash:    fmt.Sprintf("hash%04d", i),
		})
	}
	if err := shard.InsertClicks(ctx, events); err != nil {
		t.Fatalf("InsertClicks: %v", err)
	}
	row, err := db.QueryRow(ctx, `SELECT count(*)::bigint FROM click_events`)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if row[0] != "600" {
		t.Fatalf("click_events rows = %v; want 600", row[0])
	}
	// Values and ordering survived the round trip.
	one, err := db.QueryRow(ctx,
		`SELECT code, clicked_at_text, referrer, user_agent, ip_hash FROM (
		   SELECT code, referrer, user_agent, ip_hash,
		          EXTRACT(EPOCH FROM clicked_at)::bigint::text AS clicked_at_text
		     FROM click_events WHERE user_agent = $1) t`, "agent/599")
	if err != nil {
		t.Fatalf("select one: %v", err)
	}
	wantTS := fmt.Sprintf("%d", base.Add(599*time.Second).Unix())
	if one[0] != "code004" || one[1] != wantTS || one[2] != "https://ref.example/x" || one[3] != "agent/599" || one[4] != "hash0599" {
		t.Fatalf("row = %#v; want code004, %s, referrer, agent/599, hash0599", one, wantTS)
	}

	// Empty batch is a no-op and does not error.
	if err := shard.InsertClicks(ctx, nil); err != nil {
		t.Errorf("InsertClicks(nil): %v", err)
	}
	// Zero ClickedAt is replaced with roughly now rather than failing.
	if err := shard.InsertClicks(ctx, []analytics.Event{{Code: "noclock", IPHash: "h"}}); err != nil {
		t.Errorf("InsertClicks(zero time): %v", err)
	}
}
