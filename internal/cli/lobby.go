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
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if len(arguments) > 0 {
		switch arguments[0] {
		case "-h", "--help", "-help", "help":
			printLobbyUsage(standardOutput)
			return 0
		case "cleanup", "pin", "unpin":
			return runLobbyMaintenance(operationContext, arguments[0], arguments[1:], standardOutput, standardError, lookupEnvironment)
		case "who":
			return runLobbyWho(operationContext, arguments[1:], standardOutput, standardError, lookupEnvironment)
		case "post":
			return runLobbyPost(operationContext, arguments[1:], standardOutput, standardError, lookupEnvironment)
		default:
			if !strings.HasPrefix(arguments[0], "-") {
				fmt.Fprintf(standardError, "orchestra lobby: unknown subcommand %q\n\n", arguments[0])
				printLobbyUsage(standardError)
				return 2
			}
		}
	}
	return runLobbyRead(operationContext, arguments, standardOutput, standardError, lookupEnvironment)
}

func printLobbyUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage:
  orchestra lobby [flags]
  orchestra lobby who [--online] [flags]
  orchestra lobby cleanup [--dry-run | --apply] [flags]
  orchestra lobby pin|unpin <sequence> [flags]
  orchestra lobby post <message> [--channel <name>] [--kind <k>] [--mention <target>...] [flags]

Subcommands:
  cleanup   Preview the hub retention policy or apply it with --apply (admin only)
  pin       Keep an entry across Lobby cleanup (admin only)
  unpin     Restore normal expiration for an entry (admin only)
  who       List lobby members with status, harness, repository, branch, channels, and summary
  post      Post a lobby message as the operator (default channel "main", default kind "guidance")

Read / Follow Flags:
  --channel string         Filter by lobby channel name or '*' for all channels (default all channels)
  --kind value             Filter by room message kind (repeatable)
  --after int              Read lobby entries strictly after this sequence number
  --limit int              Maximum number of lobby entries to return
  --follow                 Stream new lobby entries until interrupted
  --json                   Emit one JSON object per line (NDJSON)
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
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printLobbyUsage(standardOutput)
		return 0
	}

	flagSet := flag.NewFlagSet("orchestra lobby", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() {
		printLobbyUsage(standardError)
	}
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	channel := flagSet.String("channel", "", "Filter by lobby channel name or '*' for all channels")
	var kinds cliStringSliceFlag
	flagSet.Var(&kinds, "kind", "Filter by room message kind (repeatable)")
	afterSequence := flagSet.Int64("after", 0, "Read lobby entries strictly after this sequence number")
	limit := flagSet.Int("limit", 0, "Maximum number of lobby entries to return")
	follow := flagSet.Bool("follow", false, "Stream new lobby entries until interrupted")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra lobby: unexpected arguments: %s\n\n", strings.Join(flagSet.Args(), " "))
		printLobbyUsage(standardError)
		return 2
	}
	if *afterSequence < 0 {
		fmt.Fprintln(standardError, "orchestra lobby: --after must be greater than or equal to 0")
		fmt.Fprintln(standardError)
		printLobbyUsage(standardError)
		return 2
	}
	if *limit < 0 {
		fmt.Fprintln(standardError, "orchestra lobby: --limit must be greater than or equal to 0")
		fmt.Fprintln(standardError)
		printLobbyUsage(standardError)
		return 2
	}

	afterExplicit := false
	flagSet.Visit(func(visited *flag.Flag) {
		if visited.Name == "after" {
			afterExplicit = true
		}
	})

	trimmedChannel := strings.TrimSpace(*channel)
	initialResult, err := fetchRoomMessages(operationContext, connection, protocol.LobbyThreadID, roomReadRequestOptions{
		Channel:       trimmedChannel,
		AfterSequence: *afterSequence,
		Limit:         *limit,
		Kinds:         kinds.values,
	})
	if err != nil {
		if *follow && operationContext.Err() != nil {
			return 0
		}
		fmt.Fprintf(standardError, "orchestra lobby: %v\n", err)
		return 1
	}

	for _, entry := range initialResult.Messages {
		if writeErr := writeLobbyEntry(standardOutput, entry, *connection.asJSON); writeErr != nil {
			fmt.Fprintf(standardError, "orchestra lobby: %v\n", writeErr)
			return 1
		}
	}
	if !*follow {
		if !*connection.asJSON && len(initialResult.Messages) == 0 {
			fmt.Fprintln(standardOutput, "(no matching lobby entries)")
		}
		return 0
	}

	followAfter := initialResult.ThroughSequence
	if afterExplicit {
		followAfter = max(*afterSequence, initialResult.ThroughSequence)
	} else if *limit > 0 {
		followAfter = initialResult.HeadSequence
	}
	if streamErr := streamRoomActivity(operationContext, connection, roomStreamOptions{
		ThreadID:      protocol.LobbyThreadID,
		HasAfter:      true,
		AfterSequence: followAfter,
		Channel:       trimmedChannel,
		Kinds:         kinds.values,
	}, func(result orchestrator.WaitRoomResult) error {
		for _, entry := range result.Messages {
			if writeErr := writeLobbyEntry(standardOutput, entry, *connection.asJSON); writeErr != nil {
				return writeErr
			}
		}
		return nil
	}); streamErr != nil {
		fmt.Fprintf(standardError, "orchestra lobby: %v\n", streamErr)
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
