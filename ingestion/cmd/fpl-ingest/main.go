package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/AbdoAnss/fpl-data-platform/ingestion/internal/config"
	"github.com/AbdoAnss/fpl-data-platform/ingestion/internal/extractor"
	"github.com/AbdoAnss/fpl-data-platform/ingestion/internal/storage"
	fpl "github.com/AbdoAnss/go-fantasy-pl/client"
)

func main() {
	os.Exit(runCLI(os.Args[1:]))
}

func runCLI(args []string) int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	capture, err := config.Parse(args, time.Now(), os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(os.Stderr, config.Usage)
		return 0
	}
	if err != nil {
		fmt.Fprint(os.Stderr, config.Usage)
		logger.Error("invalid_arguments", "error", err.Error())
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	bucket := os.Getenv("FPL_S3_BUCKET")
	key := capture.Key()
	logger = logger.With(
		"source", "fpl",
		"endpoint", capture.Endpoint,
		"season", capture.Season,
		"slot", capture.Slot,
		"run_id", capture.RunID,
		"bucket", bucket,
		"key", key,
	)
	if err := captureSnapshot(ctx, capture, bucket, key, logger); err != nil {
		logger.Error("ingestion_failed", "error", err.Error())
		var httpError *extractor.HTTPStatusError
		if capture.Endpoint == "player-history" && errors.As(err, &httpError) &&
			(httpError.Status == http.StatusNotFound || httpError.Status == http.StatusGone) {
			return 3
		}
		return 1
	}
	return 0
}

func captureSnapshot(ctx context.Context, capture config.Capture, bucket, key string, logger *slog.Logger) error {
	store, err := storage.NewS3(ctx, bucket, os.Getenv("FPL_S3_ENDPOINT"))
	if err != nil {
		return err
	}

	exists, err := store.Exists(ctx, key)
	if err != nil {
		return err
	}
	if exists {
		logger.Info("snapshot_exists")
		return nil
	}

	options := []fpl.Option{
		fpl.WithMemoryCache(),
		fpl.WithTimeout(20 * time.Second),
		fpl.WithRateLimit(1, time.Second),
	}
	if baseURL := os.Getenv("FPL_API_BASE_URL"); baseURL != "" {
		options = append(options, fpl.WithBaseURL(strings.TrimRight(baseURL, "/")))
	}
	client, err := fpl.NewClient(options...)
	if err != nil {
		return fmt.Errorf("initialize FPL SDK: %w", err)
	}
	defer client.Close()

	logger.Info("ingestion_started")
	body, err := extractor.Fetch(ctx, client, capture.Path, logger)
	if err != nil {
		return fmt.Errorf("extract FPL response: %w", err)
	}

	extractedAt := time.Now().UTC()
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	metadata := capture.Metadata(extractedAt, digest)
	created, err := store.CreateIfMissing(ctx, key, body, metadata)
	if err != nil {
		return err
	}
	if !created {
		logger.Info("snapshot_exists")
		return nil
	}
	logger.Info("snapshot_written", "extracted_at", extractedAt, "bytes", len(body), "sha256", digest)
	return nil
}
