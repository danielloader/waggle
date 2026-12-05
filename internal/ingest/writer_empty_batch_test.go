package ingest_test

// An export that carries no events arms the flush timer, but flush returns
// early for an empty pending batch. If that early return leaves the timer set,
// merge never arms a new one and every later batch waits for the event
// threshold or for Stop.

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/danielloader/waggle/internal/ingest"
	"github.com/danielloader/waggle/internal/store"
	"github.com/danielloader/waggle/internal/store/sqlite"
)

func TestWriterFlushesAfterEmptyBatch(t *testing.T) {
	ctx := context.Background()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	w := ingest.NewWriter(st, log, ingest.WriterConfig{
		FlushEvery:  20 * time.Millisecond,
		FlushEvents: 10_000,
	})
	w.Start(ctx)
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.Stop(sctx)
	}()

	// An export with no events, resources or scopes.
	if !w.Enqueue(store.Batch{}) {
		t.Fatal("Enqueue(empty) dropped")
	}
	// Let the flush timer fire on the empty batch.
	time.Sleep(100 * time.Millisecond)

	now := time.Now().UnixNano()
	if !w.Enqueue(store.Batch{
		Resources: []store.Resource{{
			ID: 1, ServiceName: "svc",
			AttributesJSON: `{"service.name":"svc"}`,
			FirstSeenNS:    now, LastSeenNS: now,
		}},
		Scopes: []store.Scope{{ID: 1, Name: "go.test"}},
		MetricEvents: []store.MetricEvent{{
			TimeNS: now, ResourceID: 1, ScopeID: 1, ServiceName: "svc",
			AttributesJSON: `{"requests.total":1}`,
		}},
	}) {
		t.Fatal("Enqueue(real) dropped")
	}

	// The batch must be committed by the flush timer, without Stop.
	deadline := time.Now().Add(2 * time.Second)
	for {
		var n int
		if err := st.ReaderDB().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM metric_events`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("metric_events after empty batch then real batch: want 1 within 2s, got %d", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
