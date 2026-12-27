package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func runLobby(
	operationContext context.Context,
	arguments []string,
	standardInput io.Reader,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	tail := false
	if len(arguments) > 0 {
		switch arguments[0] {
		case "-h", "--help", "-help", "help":
			printLobbyUsage(standardOutput, lookupEnvironment)
			return 0
		case "cleanup", "pin", "unpin":
			return runLobbyMaintenance(operationContext, arguments[0], arguments[1:], standardOutput, standardError, lookupEnvironment)
		case "tail":
			tail = true
			arguments = arguments[1:]
		case "who":
			return runLobbyWho(operationContext, arguments[1:], standardOutput, standardError, lookupEnvironment)
		case "post":
			return runLobbyPost(operationContext, arguments[1:], standardOutput, standardError, lookupEnvironment)
		default:
			if !strings.HasPrefix(arguments[0], "-") {
				fmt.Fprintf(standardError, "orchestra lobby: unknown subcommand %q\n\n", arguments[0])
				printLobbyUsage(standardError, lookupEnvironment)
				return 2
			}
		}
	}
	return runLobbyRead(operationContext, arguments, tail, standardInput, standardOutput, standardError, lookupEnvironment)
}

func printLobbyUsage(output io.Writer, lookup func(string) (string, bool)) {
	newTerminalDisplay(output, lookup).writeUsage(output, `Usage:
  orchestra lobby [flags]
  orchestra lobby tail [flags]
  orchestra lobby who [--online] [flags]
  orchestra lobby cleanup [--dry-run | --apply] [flags]
  orchestra lobby pin|unpin <sequence> [flags]
  orchestra lobby post <message> [flags]

Subcommands:
  tail      Follow the latest matches. Press / to search and ? for keys.
  who       Show members, workspaces and status summaries
  post      Send operator guidance (defaults to the main channel)
  cleanup   Preview cleanup, or apply it with --apply (admin only)
  pin       Keep an entry across cleanup (admin only)
  unpin     Restore normal expiration (admin only)

Examples:
  orchestra lobby tail --no-presence --limit 20
  orchestra lobby tail --channel ops --kind question --kind decision
  orchestra lobby --pinned --search release

Filters:
  --channel string         Channel name (default '*' for all)
  --kind value             Message kind (repeatable)
  --from value             Author handle or role, e.g. @atlas or operator (repeatable)
  --mentions string        Match a handle, @#channel or @all
  --search string          Case-insensitive text or metadata search
  --no-presence            Omit joins and leaves
  --pinned                 Show only pinned entries
  --label value            Label expression (key, key=value or key=a|b, repeatable)

Read / Follow Flags:
  --after int              Start after this sequence, including when tailing
  --limit int              Initial matches (default 100, maximum 200)
  --follow                 Stream new entries. Interactive in a terminal
  --compact                Show one-line previews in a terminal
  --no-interactive         Use terminal scrollback without keyboard controls
  --plain                  Use the original text layout
  --json                   Emit one JSON object per line (NDJSON)

Connection:
  --endpoint string        Orchestra master HTTP or WebSocket endpoint (env ORCHESTRA_ENDPOINT)
  --token string           Bearer token matching ORCHESTRA_TOKEN (env ORCHESTRA_TOKEN)
  --config string          Path to Orchestra TOML config file (default ~/.orchestra/config.toml)
  --profile string         Configuration profile name in config.toml (default "default")
  --connection-file string Local connection discovery state file path
  --tls-ca string          CA certificate PEM path for https:// (env ORCHESTRA_TLS_CA)
  --tls-insecure           Skip TLS certificate verification (env ORCHESTRA_TLS_INSECURE)
`)
}

func printLobbyWhoUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage: orchestra lobby who [flags]

List lobby members with status, harness, repository, branch, channels, and summary.

Flags:
  --plain                  Use the original table format
  --online                 List only active (online, idle, or busy) lobby members
  --json                   Format output as JSON
  --endpoint string        Orchestra master HTTP or WebSocket endpoint (env ORCHESTRA_ENDPOINT)
  --token string           Bearer token matching ORCHESTRA_TOKEN (env ORCHESTRA_TOKEN)
  --config string          Path to Orchestra TOML config file (default ~/.orchestra/config.toml)
  --profile string         Configuration profile name in config.toml (default "default")
  --connection-file string Local connection discovery state file path
  --tls-ca string          CA certificate PEM path for https:// (env ORCHESTRA_TLS_CA)
  --tls-insecure           Skip TLS certificate verification (env ORCHESTRA_TLS_INSECURE)
`)
}

func printLobbyPostUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage: orchestra lobby post <message> [flags]

Post a message to the shared lobby chat room as the operator.

Flags:
  --channel string         Lobby channel name (default "main")
  --kind string            Lobby message kind (%s; default "guidance")
  --mention value          Optional @handle, @#channel, or @all mention target (repeatable)
  --json                   Format output as JSON
  --endpoint string        Orchestra master HTTP or WebSocket endpoint (env ORCHESTRA_ENDPOINT)
  --token string           Bearer token matching ORCHESTRA_TOKEN (env ORCHESTRA_TOKEN)
  --config string          Path to Orchestra TOML config file (default ~/.orchestra/config.toml)
  --profile string         Configuration profile name in config.toml (default "default")
  --connection-file string Local connection discovery state file path
  --tls-ca string          CA certificate PEM path for https:// (env ORCHESTRA_TLS_CA)
  --tls-insecure           Skip TLS certificate verification (env ORCHESTRA_TLS_INSECURE)
`, strings.Join(protocol.PostableRoomMessageKinds, ", "))
}

func runLobbyRead(
	operationContext context.Context,
	arguments []string,
	tail bool,
	standardInput io.Reader,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printLobbyUsage(standardOutput, lookupEnvironment)
		return 0
	}

	flagSet := flag.NewFlagSet("orchestra lobby", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() {
		printLobbyUsage(standardError, lookupEnvironment)
	}
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	channel := flagSet.String("channel", "", "Filter by lobby channel name or '*' for all channels")
	var kinds cliStringSliceFlag
	flagSet.Var(&kinds, "kind", "Filter by room message kind (repeatable)")
	afterSequence := flagSet.Int64("after", 0, "Read lobby entries strictly after this sequence number")
	limit := flagSet.Int("limit", 0, "Maximum number of lobby entries to return")
	follow := flagSet.Bool("follow", tail, "Stream new lobby entries until interrupted")
	plain := flagSet.Bool("plain", false, "Use the original plain text format")
	compact := flagSet.Bool("compact", false, "Show one-line previews")
	noInteractive := flagSet.Bool("no-interactive", false, "Append to terminal scrollback")
	var filter lobbyFilter
	var labels cliStringSliceFlag
	flagSet.Var(&labels, "label", "Filter by room label (repeatable)")
	flagSet.Var(&filter.from, "from", "Filter by author (repeatable)")
	flagSet.StringVar(&filter.search, "search", "", "Filter by text")
	flagSet.BoolVar(&filter.pinned, "pinned", false, "Only show pinned entries")
	flagSet.BoolVar(&filter.noPresence, "no-presence", false, "Omit joins and leaves")
	mentions := flagSet.String("mentions", "", "Filter by mention target")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra lobby: unexpected arguments: %s\n\n", strings.Join(flagSet.Args(), " "))
		printLobbyUsage(standardError, lookupEnvironment)
		return 2
	}
	if *afterSequence < 0 {
		fmt.Fprintln(standardError, "orchestra lobby: --after must be greater than or equal to 0")
		fmt.Fprintln(standardError)
		printLobbyUsage(standardError, lookupEnvironment)
		return 2
	}
	if *limit < 0 {
		fmt.Fprintln(standardError, "orchestra lobby: --limit must be greater than or equal to 0")
		fmt.Fprintln(standardError)
		printLobbyUsage(standardError, lookupEnvironment)
		return 2
	}

	afterExplicit := false
	flagSet.Visit(func(visited *flag.Flag) {
		if visited.Name == "after" {
			afterExplicit = true
		}
	})

	if target := strings.TrimSpace(*mentions); target != "" {
		parsed, err := protocol.ParseRoomMentions("", []string{target})
		if err != nil {
			fmt.Fprintf(standardError, "orchestra lobby: --mentions: %v\n", err)
			return 2
		}
		filter.mentions = parsed
	}
	feed := lobbyFeed{
		connection: connection,
		options: roomReadRequestOptions{
			Channel: strings.TrimSpace(*channel), AfterSequence: *afterSequence, Limit: *limit,
			Kinds: kinds.values, Labels: labels.values,
		},
		filter: filter,
	}
	display := newTerminalDisplay(standardOutput, lookupEnvironment).withSearch(filter.search)
	pretty := display.width > 0 && !*plain && !*connection.asJSON
	interactive := pretty && *follow && !*noInteractive && isTerminal(standardInput)
	initial, err := feed.read(operationContext, (tail || interactive) && !afterExplicit, feed.limit())
	if err != nil {
		if *follow && operationContext.Err() != nil {
			return 0
		}
		fmt.Fprintf(standardError, "orchestra lobby: %v\n", suggestSmallerLimit(err))
		return 1
	}
	after := max(*afterSequence, initial.ThroughSequence)
	if !afterExplicit && *limit > 0 {
		after = initial.HeadSequence
	}

	if interactive {
		err = runLobbyScreen(operationContext, standardInput, standardOutput, feed, initial.Messages, after, display, *compact)
	} else {
		emit := func(batch lobbyBatch) error {
			for _, entry := range batch.messages {
				if pretty {
					if _, err := fmt.Fprintln(standardOutput, display.message(entry, *compact)); err != nil {
						return err
					}
				} else if err := writeLobbyEntry(standardOutput, entry, *connection.asJSON); err != nil {
					return err
				}
			}
			return nil
		}
		if pretty {
			title := "Lobby"
			if *follow {
				title += " · following"
			}
			fmt.Fprintln(standardOutput, display.heading(title, feed.description()))
		}
		err = emit(lobbyBatch{messages: initial.Messages})
		if err == nil && *follow {
			err = feed.follow(operationContext, after, false, emit)
		} else if !*follow && !*connection.asJSON && len(initial.Messages) == 0 {
			fmt.Fprintln(standardOutput, "(no matching lobby entries)")
		}
	}
	if err != nil {
		fmt.Fprintf(standardError, "orchestra lobby: %v\n", err)
		return 1
	}
	return 0
}

func writeLobbyEntry(output io.Writer, entry protocol.RoomMessage, asJSON bool) error {
	if asJSON {
		return writeCompactJSONLine(output, entry)
	}
	if entry.Pinned {
		fmt.Fprint(output, "[pinned] ")
	}
	channel := protocol.EffectiveRoomChannel(entry.Channel)
	author := formatRoomAuthor(entry.Author)
	if entry.Kind == protocol.RoomMessageKindPresence {
		body := compactLine(formatRoomMessageBody(entry, 0), 200)
		_, err := fmt.Fprintf(output, "#%d  --  [%s]  %s  (%s)  %s\n", entry.Sequence, channel, entry.Kind, author, body)
		return err
	}
	body := formatRoomMessageBody(entry, 0)
	header := fmt.Sprintf("#%d  [%s]  %s  %s", entry.Sequence, channel, entry.Kind, author)
	if topic := strings.TrimSpace(entry.Topic); topic != "" {
		header += fmt.Sprintf("  (%s)", compactLine(topic, 48))
	}
	_, err := fmt.Fprintf(output, "%s: %s\n", header, body)
	return err
}

func runLobbyWho(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printLobbyWhoUsage(standardOutput)
		return 0
	}

	flagSet := flag.NewFlagSet("orchestra lobby who", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() {
		printLobbyWhoUsage(standardError)
	}
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	plain := flagSet.Bool("plain", false, "Use the original table format")
	onlineOnly := flagSet.Bool("online", false, "List only active (online, idle, or busy) lobby members")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra lobby who: unexpected arguments: %s\n\n", strings.Join(flagSet.Args(), " "))
		printLobbyWhoUsage(standardError)
		return 2
	}

	query := url.Values{}
	if *onlineOnly {
		query.Set("onlineOnly", "true")
	}

	var result orchestrator.ListMailboxesResult
	if err := connection.requestJSON(operationContext, http.MethodGet, "/api/mail/agents", query, nil, &result); err != nil {
		fmt.Fprintf(standardError, "orchestra lobby who: %v\n", err)
		return 1
	}

	members := make([]protocol.AgentMailbox, 0, len(result.Mailboxes))
	for _, mailbox := range result.Mailboxes {
		if protocol.IsLobbyMemberMailbox(mailbox) {
			members = append(members, mailbox)
		}
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, orchestrator.ListMailboxesResult{Mailboxes: members})
	}
	if len(members) == 0 {
		fmt.Fprintln(standardOutput, "No lobby members registered.")
		return 0
	}

	if display := newTerminalDisplay(standardOutput, lookupEnvironment); display.width > 0 && !*plain {
		fmt.Fprintln(standardOutput, display.roster(members))
		return 0
	}

	table := tabwriter.NewWriter(standardOutput, 0, 2, 2, ' ', 0)
	fmt.Fprintln(table, "ADDRESS\tSTATUS\tHARNESS\tREPOSITORY\tBRANCH\tCHANNELS\tSUMMARY")
	for _, member := range members {
		channelsLabel := "-"
		if len(member.Channels) > 0 {
			channelsLabel = strings.Join(member.Channels, ",")
		}
		summaryLabel := defaultIfEmpty(strings.Join(strings.Fields(member.Summary), " "), "-")
		fmt.Fprintf(
			table,
			"%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			member.Address,
			member.Status,
			defaultIfEmpty(member.Harness, "-"),
			defaultIfEmpty(member.Repository, "-"),
			defaultIfEmpty(member.Branch, "-"),
			channelsLabel,
			summaryLabel,
		)
	}
	_ = table.Flush()
	return 0
}

func runLobbyPost(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printLobbyPostUsage(standardOutput)
		return 0
	}

	flagSet := flag.NewFlagSet("orchestra lobby post", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() {
		printLobbyPostUsage(standardError)
	}
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	channel := flagSet.String("channel", protocol.DefaultRoomChannel, "Lobby channel name (default \"main\")")
	kind := flagSet.String("kind", "guidance", "Lobby message kind ("+strings.Join(protocol.PostableRoomMessageKinds, ", ")+")")
	var mentions cliStringSliceFlag
	flagSet.Var(&mentions, "mention", "Optional @handle, @#channel, or @all mention target (repeatable)")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() != 1 {
		fmt.Fprintln(standardError, "orchestra lobby post: expected <message>")
		fmt.Fprintln(standardError)
		printLobbyPostUsage(standardError)
		return 2
	}

	result, err := postRoomMessage(operationContext, connection, protocol.LobbyThreadID, orchestrator.PostRoomMessageInput{
		Channel:  strings.TrimSpace(*channel),
		Kind:     *kind,
		Body:     flagSet.Arg(0),
		Mentions: mentions.values,
	})
	if err != nil {
		fmt.Fprintf(standardError, "orchestra lobby post: %v\n", err)
		return 1
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}
	fmt.Fprintf(
		standardOutput,
		"Posted lobby message #%d (%s, channel=%s, kind=%s)\n",
		result.Message.Sequence,
		result.Message.ID,
		protocol.EffectiveRoomChannel(result.Message.Channel),
		result.Message.Kind,
	)
	return 0
}
