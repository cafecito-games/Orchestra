package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
)

func runLobbyMaintenance(ctx context.Context, action string, arguments []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) int {
	flags := flag.NewFlagSet("orchestra lobby "+action, flag.ContinueOnError)
	flags.SetOutput(stderr)
	connection := registerOperatorFlags(flags, lookup)
	var apply, dryRun bool
	if action == "cleanup" {
		flags.BoolVar(&apply, "apply", false, "Delete expired entries and hide stale offline members")
		flags.BoolVar(&dryRun, "dry-run", false, "Preview cleanup without changing the Lobby (default)")
	}
	flags.Usage = func() {
		if action == "cleanup" {
			fmt.Fprintln(flags.Output(), "Usage: orchestra lobby cleanup [--dry-run | --apply] [flags]")
		} else {
			fmt.Fprintf(flags.Output(), "Usage: orchestra lobby %s <sequence> [flags]\n", action)
		}
		fmt.Fprintln(flags.Output(), "Requires administrator access. Supports --json and the connection flags in orchestra lobby --help.")
	}
	if hasHelpFlag(arguments) {
		flags.SetOutput(stdout)
		flags.Usage()
		return 0
	}
	if err := flags.Parse(normalizeFlagOrder(flags, arguments)); err != nil {
		return 2
	}
	if action == "cleanup" {
		if flags.NArg() != 0 || (apply && dryRun) {
			flags.Usage()
			return 2
		}
		var result orchestrator.LobbyCleanupResult
		if err := connection.requestJSON(ctx, http.MethodPost, "/api/lobby/cleanup", nil, map[string]bool{"apply": apply}, &result); err != nil {
			fmt.Fprintf(stderr, "orchestra lobby cleanup: %v\n", err)
			return 1
		}
		if *connection.asJSON {
			return writePrettyJSON(stdout, stderr, result)
		}
		if result.DryRun {
			fmt.Fprintln(stdout, "Dry run. Use --apply to remove expired entries and hide offline members.")
		} else {
			fmt.Fprintln(stdout, "Cleanup complete.")
		}
		fmt.Fprintf(stdout, "Expired entries: %d (%d presence, %d conversations, %d decisions and contracts)\nOffline roster entries: %d\n",
			result.TotalMessages(), result.Presence, result.Messages, result.Decisions, result.Offline)
		return 0
	}

	sequence, err := strconv.ParseInt(flags.Arg(0), 10, 64)
	if flags.NArg() != 1 || err != nil || sequence < 1 {
		flags.Usage()
		return 2
	}
	var result struct {
		Sequence int64 `json:"sequence"`
		Pinned   bool  `json:"pinned"`
	}
	body := map[string]any{"sequence": sequence, "pinned": action == "pin"}
	if err := connection.requestJSON(ctx, http.MethodPost, "/api/lobby/pin", nil, body, &result); err != nil {
		fmt.Fprintf(stderr, "orchestra lobby %s: %v\n", action, err)
		return 1
	}
	if *connection.asJSON {
		return writePrettyJSON(stdout, stderr, result)
	}
	if result.Pinned {
		fmt.Fprintf(stdout, "Lobby #%d pinned.\n", result.Sequence)
	} else {
		fmt.Fprintf(stdout, "Lobby #%d unpinned.\n", result.Sequence)
	}
	return 0
}
