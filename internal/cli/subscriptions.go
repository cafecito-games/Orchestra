package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/subscriptions"
)

const subscriptionsUsage = `Usage: orchestra subscriptions list [--json]
       orchestra subscriptions validate

Inspect static contract watches for this checkout without connecting to a hub.
Merge ~/.orchestra/subscriptions.yaml, .orchestra/subscriptions.yaml and
.orchestra/subscriptions.local.yaml by name, in increasing precedence.
`

func runSubscriptions(ctx context.Context, args []string, out, stderr io.Writer, lookup func(string) (string, bool)) int {
	if hasHelpFlag(args) || (len(args) == 1 && args[0] == "help") {
		fmt.Fprint(out, subscriptionsUsage)
		return 0
	}
	asJSON := len(args) == 2 && args[0] == "list" && args[1] == "--json"
	if !asJSON && (len(args) != 1 || (args[0] != "validate" && args[0] != "list")) {
		fmt.Fprint(stderr, subscriptionsUsage)
		return 2
	}
	dir, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(stderr, "orchestra subscriptions: cannot resolve current directory")
		return 1
	}
	entries, err := subscriptions.Load(ctx, localstate.HomeDirectory(lookup), dir)
	if err != nil {
		fmt.Fprintln(stderr, "orchestra subscriptions:", err)
		return 1
	}
	if args[0] == "validate" {
		fmt.Fprintf(out, "Valid configuration (%d active subscriptions)\n", len(entries))
		return 0
	}
	if asJSON {
		return writePrettyJSON(out, stderr, entries)
	}
	if len(entries) == 0 {
		fmt.Fprintln(out, "No active subscriptions.")
	}
	for _, entry := range entries {
		fmt.Fprintf(out, "%s  %s", entry.Name, entry.Repository)
		if entry.Issue != 0 {
			fmt.Fprintf(out, "#%d", entry.Issue)
		}
		fmt.Fprintf(out, "\n  events  %s\n", strings.Join(entry.Events, ", "))
		if len(entry.Paths) > 0 {
			fmt.Fprintf(out, "  paths   %s\n", strings.Join(entry.Paths, ", "))
		}
		fmt.Fprintf(out, "  from    %s\n", strings.Join(entry.Sources, " -> "))
	}
	return 0
}
