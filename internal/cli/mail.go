package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func runMail(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if len(arguments) == 0 {
		printMailUsage(standardError)
		return 2
	}
	action := arguments[0]
	remaining := arguments[1:]

	switch action {
	case "-h", "--help", "help":
		printMailUsage(standardOutput)
		return 0
	case "agents", "who", "list":
		return runMailAgents(operationContext, remaining, standardOutput, standardError, lookupEnvironment)
	case "send":
		return runMailSend(operationContext, remaining, standardOutput, standardError, lookupEnvironment)
	case "inbox", "read":
		return runMailInbox(operationContext, remaining, false, standardOutput, standardError, lookupEnvironment)
	case "tail":
		return runMailInbox(operationContext, remaining, true, standardOutput, standardError, lookupEnvironment)
	case "watch":
		return runMailWatch(operationContext, remaining, standardOutput, standardError, lookupEnvironment)
	case "rename":
		return runMailRename(operationContext, remaining, standardOutput, standardError, lookupEnvironment)
	default:
		fmt.Fprintf(standardError, "orchestra mail: unknown subcommand %q\n\n", action)
		printMailUsage(standardError)
		return 2
	}
}

func printMailUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage: orchestra mail <subcommand> [flags]

Subcommands:
  agents                         List registered <handle>@<host> agent mailboxes (aliases: who, list)
  send   <to> <body>             Send mail to an agent mailbox (waking it immediately when supported)
  inbox  [address]               Read messages in an agent or operator mailbox (alias: read); --follow streams new mail
  tail   [address]               Follow an inbox, starting with unread mail
  watch  <address>               Follow direct mail and lobby mentions for one mailbox in a single stream
  rename <address> <new-name>    Rename an agent mailbox handle while keeping its previous address as an alias
`)
}

func runMailAgents(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mail agents", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	host := flagSet.String("host", "", "Filter mailboxes by host name")
	onlineOnly := flagSet.Bool("online", false, "List only active (online, idle, or busy) mailboxes")
	includeAll := flagSet.Bool("all", false, "Include released instance mailboxes")
	workspace := flagSet.String("workspace", "", "Filter mailboxes by workspace substring")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() != 0 {
		fmt.Fprintln(standardError, "orchestra mail agents: unexpected positional arguments")
		return 2
	}

	query := url.Values{}
	query.Set("includeHidden", "true")
	if strings.TrimSpace(*host) != "" {
		query.Set("host", strings.TrimSpace(*host))
	}
	if *onlineOnly {
		query.Set("onlineOnly", "true")
	}
	if *includeAll {
		query.Set("includeReleased", "true")
	}
	if strings.TrimSpace(*workspace) != "" {
		query.Set("workspace", strings.TrimSpace(*workspace))
	}

	var result orchestrator.ListMailboxesResult
	if err := connection.requestJSON(operationContext, http.MethodGet, "/api/mail/agents", query, nil, &result); err != nil {
		fmt.Fprintf(standardError, "orchestra mail agents: %v\n", err)
		return 1
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}
	if len(result.Mailboxes) == 0 {
		fmt.Fprintln(standardOutput, "No agent mailboxes registered.")
		return 0
	}

	table := tabwriter.NewWriter(standardOutput, 0, 2, 2, ' ', 0)
	fmt.Fprintln(table, "ADDRESS\tSTATUS\tKIND\tHARNESS\tUNREAD\tWORKSPACE\tALIASES")
	for _, mailbox := range result.Mailboxes {
		workspaceLabel := mailbox.Workspace
		if workspaceLabel == "" {
			workspaceLabel = "-"
		}
		aliasesLabel := "-"
		if len(mailbox.Aliases) > 0 {
			aliasesLabel = strings.Join(mailbox.Aliases, ",")
		}
		harnessLabel := mailbox.Harness
		if harnessLabel == "" {
			harnessLabel = "-"
		}
		fmt.Fprintf(
			table,
			"%s\t%s\t%s\t%s\t%d\t%s\t%s\n",
			mailbox.Address,
			mailbox.Status,
			mailbox.Kind,
			harnessLabel,
			mailbox.UnreadCount,
			workspaceLabel,
			aliasesLabel,
		)
	}
	_ = table.Flush()
	return 0
}

func runMailSend(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mail send", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	subject := flagSet.String("subject", "", "Optional mail subject")
	fromAddress := flagSet.String("from", "", "Optional operator sender handle or <handle>@<host>")
	replyToID := flagSet.String("reply-to", "", "Optional message ID being replied to")
	noWake := flagSet.Bool("no-wake", false, "Deliver to inbox without waking/pushing the target agent")
	idempotencyKey := flagSet.String("idempotency-key", "", "Optional idempotency key")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() != 2 {
		fmt.Fprintln(standardError, "orchestra mail send: expected <to> <body>")
		return 2
	}

	effectiveKey := strings.TrimSpace(*idempotencyKey)
	if effectiveKey == "" {
		effectiveKey = protocol.NewIdentifier("cli")
	}
	wake := !*noWake

	requestBody := orchestrator.SendMailInput{
		IdempotencyKey: effectiveKey,
		From:           strings.TrimSpace(*fromAddress),
		To:             flagSet.Arg(0),
		ReplyToID:      strings.TrimSpace(*replyToID),
		Subject:        *subject,
		Body:           flagSet.Arg(1),
		Wake:           &wake,
	}

	var result orchestrator.SendMailResult
	if err := connection.requestJSON(operationContext, http.MethodPost, "/api/mail/messages", nil, requestBody, &result); err != nil {
		fmt.Fprintf(standardError, "orchestra mail send: %v\n", err)
		return 1
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}
	mode := result.Message.DeliveryMode
	if mode == "" {
		mode = result.DeliveryMode
	}
	fmt.Fprintf(
		standardOutput,
		"Sent mail %s (%s -> %s, deliveryMode=%s, wakeDispatched=%t, pushAttempted=%t, replayed=%t)\n",
		result.Message.ID,
		result.Message.FromAddress,
		result.Message.ToAddress,
		protocol.FormatDeliveryMode(mode),
		result.Message.WakeDispatched,
		result.Message.PushAttemptedAt != "",
		result.Replayed,
	)
	if result.DeliveryHint != "" {
		fmt.Fprintf(standardOutput, "Note: %s\n", result.DeliveryHint)
	}
	return 0
}

// An older hub ignores waitMs and answers at once. Pace empty polls so a
// follower never spins against it.
const (
	mailFollowFastResponse = time.Second
	mailFollowRetryDelay   = 2 * time.Second
)

type mailFeed struct {
	connection operatorConnectionFlags
	address    string
	box        string
	unreadOnly bool
	limit      int
	markRead   bool
}

func (feed mailFeed) read(
	operationContext context.Context,
	afterSequence int64,
	waitMilliseconds int,
) (orchestrator.ReadMailResult, error) {
	query := url.Values{}
	if feed.address != "" {
		query.Set("address", feed.address)
	}
	if feed.box != "" {
		query.Set("box", feed.box)
	}
	if feed.unreadOnly {
		query.Set("unreadOnly", "true")
	}
	if afterSequence > 0 {
		query.Set("afterSequence", strconv.FormatInt(afterSequence, 10))
	}
	if feed.limit > 0 {
		query.Set("limit", strconv.Itoa(feed.limit))
	}
	query.Set("markRead", strconv.FormatBool(feed.markRead))
	requestTimeout := operatorRequestTimeout
	if waitMilliseconds > 0 {
		query.Set("waitMs", strconv.Itoa(waitMilliseconds))
		requestTimeout = max(
			time.Duration(waitMilliseconds)*time.Millisecond+roomWaitRequestBuffer,
			operatorRequestTimeout,
		)
	}

	var result orchestrator.ReadMailResult
	err := feed.connection.requestJSONWithTimeout(
		operationContext, http.MethodGet, "/api/mail/messages", query, nil, &result, requestTimeout,
	)
	return result, err
}

// backlog emits every stored message after afterSequence that matches the
// feed, and returns the mailbox and the cursor to follow from.
func (feed mailFeed) backlog(
	operationContext context.Context,
	afterSequence int64,
	emit func(protocol.MailMessage) error,
) (protocol.AgentMailbox, int64, error) {
	for {
		result, err := feed.read(operationContext, afterSequence, 0)
		if err != nil {
			return protocol.AgentMailbox{}, afterSequence, err
		}
		advanced := false
		for _, message := range result.Messages {
			if message.Sequence <= afterSequence {
				continue
			}
			afterSequence = message.Sequence
			advanced = true
			if err := emit(message); err != nil {
				return result.Mailbox, afterSequence, err
			}
		}
		if !result.HasMore || !advanced {
			return result.Mailbox, afterSequence, nil
		}
	}
}

// follow emits mail that arrives after afterSequence until the context ends.
func (feed mailFeed) follow(
	operationContext context.Context,
	afterSequence int64,
	emit func(protocol.MailMessage) error,
) error {
	for {
		if operationContext.Err() != nil {
			return nil
		}
		startedAt := time.Now()
		result, err := feed.read(operationContext, afterSequence, protocol.MaximumWaitMilliseconds)
		if err != nil {
			if operationContext.Err() != nil {
				return nil
			}
			return err
		}
		for _, message := range result.Messages {
			if message.Sequence <= afterSequence {
				continue
			}
			afterSequence = message.Sequence
			if err := emit(message); err != nil {
				return err
			}
		}
		if len(result.Messages) == 0 && time.Since(startedAt) < mailFollowFastResponse {
			select {
			case <-operationContext.Done():
				return nil
			case <-time.After(mailFollowRetryDelay):
			}
		}
	}
}

func writeMailMessage(output io.Writer, message protocol.MailMessage) error {
	stateLabel := "read"
	if !message.Read {
		stateLabel = "unread"
	}
	if _, err := fmt.Fprintf(output, "\n[#%d %s | %s | %s -> %s | %s]\n", message.Sequence, message.ID, stateLabel, message.FromAddress, message.ToAddress, message.CreatedAt); err != nil {
		return err
	}
	if message.Subject != "" {
		if _, err := fmt.Fprintf(output, "Subject: %s\n", message.Subject); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(output, message.Body)
	return err
}

func printMailInboxUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage:
  orchestra mail inbox [address] [flags]
  orchestra mail tail  [address] [flags]

Read an agent or operator mailbox. "tail" follows the inbox and starts with
unread mail unless --after is given.

Flags:
  --box string     Mail folder: inbox or sent (default "inbox")
  --unread         Show only unread messages (default for tail)
  --after int      Show messages after this sequence number
  --limit int      Maximum messages per request (default %d)
  --mark-read      Mark returned inbox messages as read
  --follow         Stream new inbox messages until interrupted (default for tail).
                   With --json, emits one JSON message per line
  --json           Emit JSON

Connection flags (--endpoint, --token, --config, --profile, --tls-ca) match the other operator commands.
`, protocol.DefaultMailReadLimit)
}

func runMailInbox(
	operationContext context.Context,
	arguments []string,
	tail bool,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printMailInboxUsage(standardOutput)
		return 0
	}
	flagSet := flag.NewFlagSet("orchestra mail inbox", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() { printMailInboxUsage(standardError) }
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	box := flagSet.String("box", "inbox", "Mail folder: inbox or sent")
	unreadOnly := flagSet.Bool("unread", tail, "Show only unread messages")
	afterSequence := flagSet.Int64("after", 0, "Show messages after sequence number")
	limit := flagSet.Int("limit", protocol.DefaultMailReadLimit, "Maximum messages to return")
	markRead := flagSet.Bool("mark-read", false, "Mark returned inbox messages as read")
	follow := flagSet.Bool("follow", tail, "Stream new inbox messages until interrupted")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 1 {
		fmt.Fprintln(standardError, "orchestra mail inbox: expected at most one [address] argument")
		return 2
	}
	if *afterSequence < 0 {
		fmt.Fprintln(standardError, "orchestra mail inbox: --after must be greater than or equal to 0")
		return 2
	}

	feed := mailFeed{
		connection: connection,
		address:    flagSet.Arg(0),
		box:        strings.TrimSpace(*box),
		unreadOnly: *unreadOnly,
		limit:      *limit,
		markRead:   *markRead,
	}

	if *follow {
		if !strings.EqualFold(feed.box, "inbox") && feed.box != "" {
			fmt.Fprintln(standardError, "orchestra mail inbox: --follow only supports the inbox folder")
			return 2
		}
		emit := func(message protocol.MailMessage) error {
			if *connection.asJSON {
				return writeCompactJSONLine(standardOutput, message)
			}
			return writeMailMessage(standardOutput, message)
		}
		_, cursor, err := feed.backlog(operationContext, *afterSequence, emit)
		if err == nil {
			err = feed.follow(operationContext, cursor, emit)
		}
		if err != nil && operationContext.Err() == nil {
			fmt.Fprintf(standardError, "orchestra mail inbox: %v\n", err)
			return 1
		}
		return 0
	}

	result, err := feed.read(operationContext, *afterSequence, 0)
	if err != nil {
		fmt.Fprintf(standardError, "orchestra mail inbox: %v\n", err)
		return 1
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}
	fmt.Fprintf(standardOutput, "Mailbox: %s (status=%s, unread=%d)\n", result.Mailbox.Address, result.Mailbox.Status, result.Mailbox.UnreadCount)
	if len(result.Messages) == 0 {
		fmt.Fprintln(standardOutput, "No messages.")
		return 0
	}
	for _, message := range result.Messages {
		_ = writeMailMessage(standardOutput, message)
	}
	return 0
}

// mailWatchItem is one line of "orchestra mail watch --json".
type mailWatchItem struct {
	Type    string                `json:"type"`
	Address string                `json:"address"`
	Mail    *protocol.MailMessage `json:"mail,omitempty"`
	Message *protocol.RoomMessage `json:"message,omitempty"`
}

const (
	mailWatchItemMail         = "mail"
	mailWatchItemLobbyMention = "lobby_mention"
)

func printMailWatchUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage: orchestra mail watch <address> [flags]

Follow everything addressed to one mailbox in a single stream: direct mail and
lobby posts that mention its handle or @all. Starts with unread mail and with
lobby posts made after the command starts. Nothing is marked read.

With --json, emits one object per line:
  {"type":"mail","address":"...","mail":{...}}
  {"type":"lobby_mention","address":"...","message":{...}}

Flags:
  --after int         Start with mail after this sequence number instead of unread mail
  --lobby-after int   Start with lobby mentions after this lobby sequence number
  --json              Emit one JSON object per line (NDJSON)

Connection flags (--endpoint, --token, --config, --profile, --tls-ca) match the other operator commands.
`)
}

func runMailWatch(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printMailWatchUsage(standardOutput)
		return 0
	}
	flagSet := flag.NewFlagSet("orchestra mail watch", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() { printMailWatchUsage(standardError) }
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	afterSequence := flagSet.Int64("after", 0, "Start with mail after this sequence number")
	lobbyAfterSequence := flagSet.Int64("lobby-after", 0, "Start with lobby mentions after this lobby sequence number")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() != 1 {
		fmt.Fprintln(standardError, "orchestra mail watch: expected exactly one <address> argument")
		return 2
	}
	if *afterSequence < 0 || *lobbyAfterSequence < 0 {
		fmt.Fprintln(standardError, "orchestra mail watch: --after and --lobby-after must be greater than or equal to 0")
		return 2
	}
	lobbyAfterExplicit := false
	flagSet.Visit(func(visited *flag.Flag) {
		if visited.Name == "lobby-after" {
			lobbyAfterExplicit = true
		}
	})

	var outputMutex sync.Mutex
	address := flagSet.Arg(0)
	write := func(item mailWatchItem) error {
		outputMutex.Lock()
		defer outputMutex.Unlock()
		item.Address = address
		if *connection.asJSON {
			return writeCompactJSONLine(standardOutput, item)
		}
		if item.Mail != nil {
			return writeMailMessage(standardOutput, *item.Mail)
		}
		return writeLobbyEntry(standardOutput, *item.Message, false)
	}
	emitMail := func(message protocol.MailMessage) error {
		return write(mailWatchItem{Type: mailWatchItemMail, Mail: &message})
	}

	mail := mailFeed{
		connection: connection,
		address:    address,
		box:        "inbox",
		unreadOnly: *afterSequence == 0,
		limit:      protocol.MaximumMailReadLimit,
	}
	fail := func(err error) int {
		if operationContext.Err() != nil {
			return 0
		}
		fmt.Fprintf(standardError, "orchestra mail watch: %v\n", err)
		return 1
	}

	// Fix the lobby cursor before draining the mail backlog so a mention
	// posted during the drain is still reported.
	lobby := lobbyFeed{
		connection: connection,
		options:    roomReadRequestOptions{Channel: protocol.AllRoomChannels, Limit: 1},
	}
	lobbyCursor := *lobbyAfterSequence
	if !lobbyAfterExplicit {
		head, err := fetchRoomMessages(operationContext, connection, protocol.LobbyThreadID, lobby.options)
		if err != nil {
			return fail(err)
		}
		lobbyCursor = head.HeadSequence
	}

	mailbox, mailCursor, err := mail.backlog(operationContext, *afterSequence, emitMail)
	if err != nil {
		return fail(err)
	}
	address = mailbox.Address
	mentions, err := protocol.ParseRoomMentions("", []string{"@" + mailbox.Handle})
	if err != nil {
		return fail(err)
	}
	lobby.filter.mentions = mentions

	watchContext, cancelWatch := context.WithCancel(operationContext)
	defer cancelWatch()
	failures := make(chan error, 2)
	go func() {
		failures <- mail.follow(watchContext, mailCursor, emitMail)
	}()
	go func() {
		failures <- lobby.follow(watchContext, lobbyCursor, false, func(batch lobbyBatch) error {
			for _, entry := range batch.messages {
				if strings.EqualFold(entry.Author.Handle, mailbox.Handle) {
					continue
				}
				if err := write(mailWatchItem{Type: mailWatchItemLobbyMention, Message: &entry}); err != nil {
					return err
				}
			}
			return nil
		})
	}()

	var firstFailure error
	for range 2 {
		if err := <-failures; err != nil && firstFailure == nil {
			firstFailure = err
			cancelWatch()
		}
	}
	if firstFailure != nil {
		return fail(firstFailure)
	}
	return 0
}

func runMailRename(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mail rename", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	connection := registerOperatorFlags(flagSet, lookupEnvironment)

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() != 2 {
		fmt.Fprintln(standardError, "orchestra mail rename: expected <current-address> <new-name>")
		return 2
	}

	requestBody := orchestrator.SetMailIdentityInput{
		Address: flagSet.Arg(0),
		Name:    flagSet.Arg(1),
	}
	var response struct {
		Mailbox protocol.AgentMailbox `json:"mailbox"`
	}
	if err := connection.requestJSON(operationContext, http.MethodPost, "/api/mail/rename", nil, requestBody, &response); err != nil {
		fmt.Fprintf(standardError, "orchestra mail rename: %v\n", err)
		return 1
	}

	if *connection.asJSON {
		return writePrettyJSON(standardOutput, standardError, response)
	}
	fmt.Fprintf(standardOutput, "Renamed mailbox to %s (aliases=%s)\n", response.Mailbox.Address, strings.Join(response.Mailbox.Aliases, ","))
	return 0
}
