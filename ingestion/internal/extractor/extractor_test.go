package extractor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	fpl "github.com/AbdoAnss/go-fantasy-pl/client"
)

func TestFetch(t *testing.T) {
	t.Parallel()
	const payload = "{ \"players\": [], \"future_field\": true }\n"
	for _, tc := range []struct {
		name       string
		status     int
		response   string
		expectBody string
		expectHits int32
	}{
		{"rate limited", 429, "", payload, 2},
		{"upstream unavailable", 503, "", payload, 2},
		{"not found", 404, "", "", 1},
		{"invalid JSON", 200, "<html>maintenance</html>", "", 1},
		{"valid response", 200, payload, payload, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/bootstrap-static/" {
					t.Errorf("unexpected path: %q", r.URL.Path)
				}
				if hits.Add(1) == 1 {
					w.WriteHeader(tc.status)
					io.WriteString(w, tc.response)
					return
				}
				io.WriteString(w, payload)
			}))
			defer server.Close()
			client, err := fpl.NewClient(fpl.WithMemoryCache(), fpl.WithBaseURL(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			logger := slog.New(slog.DiscardHandler)
			body, err := Fetch(ctx, client, "/bootstrap-static/", logger)
			if tc.expectBody == "" && err == nil {
				t.Fatal("expected the capture to fail")
			}
			if tc.expectBody != "" && err != nil {
				t.Fatalf("expected a successful capture: %v", err)
			}
			if string(body) != tc.expectBody {
				t.Fatalf("response = %q, want %q", body, tc.expectBody)
			}
			if hits.Load() != tc.expectHits {
				t.Fatalf("got %d requests, want %d", hits.Load(), tc.expectHits)
			}
		})
	}
}

func TestFetchCancellationDuringBackoff(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client, err := fpl.NewClient(fpl.WithMemoryCache(), fpl.WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	logger := slog.New(slog.DiscardHandler)
	if _, err := Fetch(ctx, client, "/fixtures/", logger); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
}

func TestRetryDelay(t *testing.T) {
	now := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		"5": 5 * time.Second,
		now.Add(8 * time.Second).Format(http.TimeFormat): 8 * time.Second,
		"999": 999 * time.Second,
		"bad": 0,
		now.Add(-time.Second).Format(http.TimeFormat): 0,
	} {
		if got := retryDelay(value, now); got != want {
			t.Errorf("retryDelay(%q) = %v, want %v", value, got, want)
		}
	}
}
