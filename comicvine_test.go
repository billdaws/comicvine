package comicvine_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/billdaws/comicvine"
)

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /search/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"error": "OK",
			"results": []map[string]any{
				{"id": 1, "name": "Astounding Comics", "start_year": "1940", "publisher": map[string]any{"name": "Timely"}},
			},
		})
	})
	mux.HandleFunc("GET /issues/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"error": "OK",
			"results": []map[string]any{
				{"id": 101, "issue_number": "1", "name": "First Issue", "volume": map[string]any{"id": 1}},
				{"id": 102, "issue_number": "2", "name": "Second Issue", "volume": map[string]any{"id": 1}},
			},
		})
	})
	return httptest.NewServer(mux)
}

func TestSearchVolumes(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()

	client := comicvine.NewClientWithInterval(srv.URL, "test-key", time.Hour)
	vols, err := client.SearchVolumes("astounding").Do(context.Background())
	if err != nil {
		t.Fatalf("SearchVolumes: %v", err)
	}
	if len(vols) == 0 {
		t.Fatal("expected at least one volume")
	}
	if vols[0].Name != "Astounding Comics" {
		t.Errorf("name = %q, want %q", vols[0].Name, "Astounding Comics")
	}
	if vols[0].Publisher != "Timely" {
		t.Errorf("publisher = %q, want %q", vols[0].Publisher, "Timely")
	}
}

func TestGetIssues(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()

	client := comicvine.NewClientWithInterval(srv.URL, "test-key", time.Hour)
	issues, err := client.GetIssues(1).Do(context.Background())
	if err != nil {
		t.Fatalf("GetIssues: %v", err)
	}
	if len(issues) != 2 {
		t.Fatalf("len(issues) = %d, want 2", len(issues))
	}
	if issues[0].IssueNumber != "1" {
		t.Errorf("IssueNumber = %q, want %q", issues[0].IssueNumber, "1")
	}
	if issues[0].VolumeID != 1 {
		t.Errorf("VolumeID = %d, want 1", issues[0].VolumeID)
	}
}

func TestRateLimit(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		json.NewEncoder(w).Encode(map[string]any{"error": "OK", "results": []any{}})
	}))
	defer srv.Close()

	const interval = 80 * time.Millisecond
	client := comicvine.NewClientWithInterval(srv.URL, "test-key", interval)
	ctx := context.Background()

	// First call uses the initial token — should be fast.
	start := time.Now()
	client.SearchVolumes("q1").Do(ctx)
	firstDuration := time.Since(start)

	// Second call must wait for the bucket to refill.
	start = time.Now()
	client.SearchVolumes("q2").Do(ctx)
	secondDuration := time.Since(start)

	if firstDuration > interval/2 {
		t.Errorf("first call took %v; want < %v (should use initial token)", firstDuration, interval/2)
	}
	if secondDuration < interval/2 {
		t.Errorf("second call took %v; want >= %v (should wait for rate limit)", secondDuration, interval/2)
	}
	if calls.Load() != 2 {
		t.Errorf("server received %d calls, want 2", calls.Load())
	}
}

func TestSingleFlight(t *testing.T) {
	var calls atomic.Int64
	unblock := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-unblock
		json.NewEncoder(w).Encode(map[string]any{"error": "OK", "results": []any{}})
	}))
	defer srv.Close()

	// Long rate-limit interval so only singleflight — not the rate limiter —
	// determines how many HTTP requests are made.
	client := comicvine.NewClientWithInterval(srv.URL, "test-key", time.Hour)
	ctx := context.Background()

	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client.SearchVolumes("same-query").Do(ctx)
		}()
	}

	// Give all three goroutines time to enter the singleflight group.
	time.Sleep(20 * time.Millisecond)
	close(unblock)
	wg.Wait()

	if calls.Load() != 1 {
		t.Errorf("server received %d calls, want 1 (singleflight dedup)", calls.Load())
	}
}
