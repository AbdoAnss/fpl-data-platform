package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"time"
)

const Usage = `Usage: fpl-ingest <bootstrap|fixtures|gameweek|player-history> --season YYYY-YY [--slot RFC3339] [--run-id ID]
       gameweek and player-history require --id ID
`

var seasonPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}$`)
var runIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.~:+-]{0,249}$`)

type Capture struct {
	Endpoint string
	Path     string
	EntityID int
	Season   string
	Slot     time.Time
	RunID    string
}

func Parse(args []string, now time.Time, output io.Writer) (Capture, error) {
	if len(args) == 0 {
		return Capture{}, errors.New("a command is required")
	}
	if args[0] == "-h" || args[0] == "--help" {
		return Capture{}, flag.ErrHelp
	}

	var capture Capture
	var slotText string
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&capture.Season, "season", os.Getenv("FPL_SEASON"), "current FPL season (YYYY-YY)")
	defaultSlot := now.UTC().Truncate(time.Hour)
	flags.StringVar(&slotText, "slot", defaultSlot.Format(time.RFC3339), "logical collection slot (RFC3339)")
	flags.StringVar(&capture.RunID, "run-id", "", "identifier for the job run")
	if args[0] == "gameweek" || args[0] == "player-history" {
		flags.IntVar(&capture.EntityID, "id", 0, "gameweek or player ID")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return Capture{}, err
	}
	if flags.NArg() != 0 {
		return Capture{}, errors.New("unexpected positional arguments")
	}

	switch args[0] {
	case "bootstrap":
		capture.Endpoint = "bootstrap-static"
		capture.Path = "/bootstrap-static/"
	case "fixtures":
		capture.Endpoint = "fixtures"
		capture.Path = "/fixtures/"
	case "gameweek":
		if capture.EntityID < 1 || capture.EntityID > 38 {
			return Capture{}, errors.New("gameweek --id must be between 1 and 38")
		}
		capture.Endpoint = "gameweek-live"
		capture.Path = fmt.Sprintf("/event/%d/live/", capture.EntityID)
	case "player-history":
		if capture.EntityID < 1 {
			return Capture{}, errors.New("player-history --id must be positive")
		}
		capture.Endpoint = "player-history"
		capture.Path = fmt.Sprintf("/element-summary/%d/", capture.EntityID)
	default:
		return Capture{}, fmt.Errorf("unknown command %q", args[0])
	}
	if !seasonPattern.MatchString(capture.Season) {
		return Capture{}, errors.New("--season (or FPL_SEASON) must be in YYYY-YY format")
	}
	startYear, _ := strconv.Atoi(capture.Season[:4])
	if capture.Season[5:] != fmt.Sprintf("%02d", (startYear+1)%100) {
		return Capture{}, errors.New("season years must be consecutive")
	}
	parsedSlot, err := time.Parse(time.RFC3339, slotText)
	if err != nil || parsedSlot.Nanosecond() != 0 {
		return Capture{}, errors.New("--slot must be an RFC3339 timestamp with whole-second precision")
	}
	capture.Slot = parsedSlot.UTC()
	if capture.RunID == "" {
		capture.RunID = "slot_" + capture.Slot.Format("20060102T150405Z")
	}
	if !runIDPattern.MatchString(capture.RunID) {
		return Capture{}, errors.New("--run-id must use 1–250 ASCII letters, digits, dots, underscores, tildes, colons, plus signs or hyphens and start with a letter or digit")
	}
	return capture, nil
}

func (c Capture) Key() string {
	prefix := fmt.Sprintf("bronze/%s/season=%s/date=%s/", c.Endpoint, c.Season, c.Slot.Format(time.DateOnly))
	if c.EntityID != 0 {
		prefix += fmt.Sprintf("id=%d/", c.EntityID)
	}
	return prefix + c.Slot.Format("15-04-05") + ".json"
}

// Metadata records the observation separately from the key used to retry it.
func (c Capture) Metadata(extractedAt time.Time, checksum string) map[string]string {
	metadata := map[string]string{
		"source":       "fpl",
		"endpoint":     c.Endpoint,
		"source-path":  c.Path,
		"extracted-at": extractedAt.UTC().Format(time.RFC3339Nano),
		"slot":         c.Slot.Format(time.RFC3339),
		"season":       c.Season,
		"run-id":       c.RunID,
		"status":       "success",
		"sha256":       checksum,
	}
	if c.EntityID != 0 {
		metadata["entity-id"] = strconv.Itoa(c.EntityID)
	}
	return metadata
}
