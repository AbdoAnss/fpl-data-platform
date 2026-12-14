// Package extractor fetches and validates raw FPL responses.
package extractor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	fpl "github.com/AbdoAnss/go-fantasy-pl/client"
)

const (
	maxBodySize          = 16 * 1024 * 1024
	maxAttempts          = 4
	maxRetryAfterSeconds = math.MaxInt64 / uint64(time.Second)
)

type failedAttempt struct {
	reason     error
	retryable  bool
	retryAfter time.Duration
}

type HTTPStatusError struct {
	Path   string
	Status int
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("get %s: HTTP %d", e.Path, e.Status)
}

// Fetch preserves the response bytes. The SDK provides the HTTP response,
// and this loop decides which failures should get another attempt.
func Fetch(ctx context.Context, client *fpl.Client, path string, logger *slog.Logger) ([]byte, error) {
	backoff := time.Second

	for attempt := 1; ; attempt++ {
		body, failure := fetchOnce(ctx, client, path)
		if failure == nil {
			return body, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !failure.retryable || attempt == maxAttempts {
			return nil, failure.reason
		}

		wait := max(backoff, failure.retryAfter)
		logger.Warn("fetch_retry",
			"attempt", attempt,
			"wait_ms", wait.Milliseconds(),
			"error", failure.reason.Error(),
		)

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
	}
}

func fetchOnce(ctx context.Context, client *fpl.Client, path string) ([]byte, *failedAttempt) {
	response, err := client.GetContext(ctx, path)
	if err != nil {
		return nil, &failedAttempt{
			reason:    fmt.Errorf("get %s: %w", path, err),
			retryable: true,
		}
	}
	defer response.Body.Close()

	status := response.StatusCode
	if status != http.StatusOK {
		return nil, &failedAttempt{
			reason: &HTTPStatusError{Path: path, Status: status},
			retryable: status == http.StatusTooManyRequests ||
				status == http.StatusRequestTimeout || status >= 500,
			retryAfter: retryDelay(response.Header.Get("Retry-After"), time.Now()),
		}
	}

	// Read one extra byte so an oversized response cannot look complete.
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBodySize+1))
	if err != nil {
		return nil, &failedAttempt{
			reason:    fmt.Errorf("read %s: %w", path, err),
			retryable: true,
		}
	}
	if len(body) > maxBodySize {
		return nil, &failedAttempt{reason: errors.New("FPL response exceeds 16 MiB")}
	}
	if !json.Valid(body) {
		return nil, &failedAttempt{reason: errors.New("FPL response is not valid JSON")}
	}
	return body, nil
}

func retryDelay(value string, now time.Time) time.Duration {
	// Retry-After accepts either a number of seconds or an HTTP date.
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		seconds = min(seconds, maxRetryAfterSeconds)
		return time.Duration(seconds) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return max(date.Sub(now), 0)
	}
	return 0
}
