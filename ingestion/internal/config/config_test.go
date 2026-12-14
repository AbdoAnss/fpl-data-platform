package config

import (
	"io"
	"testing"
	"time"
)

func TestCaptureKey(t *testing.T) {
	t.Setenv("FPL_SEASON", "2026-27")
	now := time.Date(2026, 12, 13, 8, 35, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		args []string
		path string
		key  string
	}{
		{
			name: "bootstrap defaults to the current UTC hour",
			args: []string{"bootstrap"},
			path: "/bootstrap-static/",
			key:  "bronze/bootstrap-static/season=2026-27/date=2026-12-13/08-00-00.json",
		},
		{
			name: "offset is normalized to UTC and can change the date",
			args: []string{"fixtures", "--slot", "2026-12-14T00:15:00+01:00"},
			path: "/fixtures/",
			key:  "bronze/fixtures/season=2026-27/date=2026-12-13/23-15-00.json",
		},
		{
			name: "gameweek is part of the key",
			args: []string{"gameweek", "--id", "15"},
			path: "/event/15/live/",
			key:  "bronze/gameweek-live/season=2026-27/date=2026-12-13/id=15/08-00-00.json",
		},
		{
			name: "player ID is part of the key",
			args: []string{"player-history", "--id", "355"},
			path: "/element-summary/355/",
			key:  "bronze/player-history/season=2026-27/date=2026-12-13/id=355/08-00-00.json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture, err := Parse(tc.args, now, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if capture.Path != tc.path || capture.Key() != tc.key {
				t.Fatalf("got path %q and key %q, want %q and %q", capture.Path, capture.Key(), tc.path, tc.key)
			}
			runID := "scheduled__2026-12-13T08:00:00+00:00"
			retryArgs := append(append([]string{}, tc.args...), "--run-id", runID)
			retry, err := Parse(retryArgs, now, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if retry.Key() != capture.Key() || retry.RunID != runID {
				t.Fatalf("run ID should change without changing the object key: %+v", retry)
			}
		})
	}
}

func TestInvalidCapture(t *testing.T) {
	t.Setenv("FPL_SEASON", "")
	for _, args := range [][]string{
		{"bootstrap"},
		{"bootstrap", "--season", "2026-28"},
		{"fixtures", "--season", "2026-27", "--slot", "yesterday"},
		{"gameweek", "--season", "2026-27", "--id", "39"},
		{"player-history", "--season", "2026-27", "--id", "0"},
	} {
		if _, err := Parse(args, time.Now(), io.Discard); err == nil {
			t.Errorf("Parse(%q) succeeded", args)
		}
	}
}
