package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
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
	case "wait":
		return runMailWait(operationContext, remaining, standardOutput, standardError, lookupEnvironment)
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
  wait   <address>               Block until mail or a lobby mention is ready, print it, and exit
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
	// mailboxID pins address to the mailbox it first resolved to.
	mailboxID  string
	box        string
	unreadOnly bool
	limit      int
	markRead   bool
}

// mailPage is one inbox response. HeadSequence is nil when the hub predates
// the field.
type mailPage struct {
	orchestrator.ReadMailResult
	HeadSequence *int64 `json:"headSequence"`
}

func (feed mailFeed) read(
	operationContext context.Context,
	afterSequence int64,
	waitMilliseconds int,
) (mailPage, error) {
	query := url.Values{}
	if feed.address != "" {
		query.Set("address", feed.address)
	}
	if feed.mailboxID != "" {
		query.Set("mailboxId", feed.mailboxID)
	}
	if feed.box != "" {
		query.Set("box", feed.box)
	}
	if feed.unreadOnly {
		query.Set("unreadOnly", "true")
	}
	if afterSequence > 0 {
		cursorName := "afterSequence"
		if feed.isSentFolder() {
			cursorName = "afterSentSequence"
		}
		query.Set(cursorName, strconv.FormatInt(afterSequence, 10))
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

	var page mailPage
	err := feed.connection.requestJSONWithTimeout(
		operationContext, http.MethodGet, "/api/mail/messages", query, nil, &page, requestTimeout,
	)
	if page.HeadSequence != nil {
		page.ReadMailResult.HeadSequence = *page.HeadSequence
	}
	return page, err
}

// pin ties later reads to the first mailbox the address resolved to, and fails
// once the address belongs to another one.
func (feed *mailFeed) pin(mailbox protocol.AgentMailbox) error {
	if feed.mailboxID == "" {
		feed.mailboxID = mailbox.ID
	}
	// An older hub ignores the pinned mailbox id and answers for whichever
	// mailbox now owns the address.
	if mailbox.ID != feed.mailboxID {
		return fmt.Errorf("address %s now resolves to a different mailbox (%s)", feed.address, mailbox.Address)
	}
	return nil
}

func (feed mailFeed) isSentFolder() bool {
	return strings.EqualFold(feed.box, "sent")
}

// cursorOf returns the number that resumes this folder after message. It is
// zero for sent mail from a hub that predates sent sequences.
func (feed mailFeed) cursorOf(message protocol.MailMessage) int64 {
	if feed.isSentFolder() {
		return message.SentSequence
	}
	return message.Sequence
}

// readBacklog returns up to the feed's limit of stored messages after
// afterSequence, reading them in pages that always fit a response. When a later
// page fails it returns the earlier ones with the error: the hub may already
// have marked them read, so the caller must still show them.
func (feed mailFeed) readBacklog(operationContext context.Context, afterSequence int64) (mailPage, error) {
	remaining := feed.limit
	if remaining <= 0 {
		remaining = protocol.DefaultMailReadLimit
	}
	remaining = min(remaining, protocol.MaximumMailReadLimit)
	requested := remaining

	var collected mailPage
	for first := true; ; first = false {
		feed.limit = min(remaining, operatorPageLimit)
		page, err := feed.read(operationContext, afterSequence, 0)
		if err == nil {
			err = feed.pin(page.Mailbox)
		}
		if err != nil {
			collected.HasMore = !first
			return collected, err
		}
		if first && feed.isSentFolder() && len(page.Messages) > 0 && page.Messages[0].SentSequence == 0 {
			if afterSequence > 0 {
				return mailPage{}, errors.New("the hub does not support paging sent mail; upgrade it or omit --after")
			}
			if !page.HasMore || requested <= operatorPageLimit {
				return page, nil
			}
			feed.limit = requested
			page, err = feed.read(operationContext, 0, 0)
			if err == nil {
				err = feed.pin(page.Mailbox)
			}
			if err != nil {
				return mailPage{}, err
			}
			return page, nil
		}
		// A hub that reports no head also ignores the pinned mailbox id. Follow the
		// mailbox's own address there, so a reassigned alias cannot mark another
		// mailbox's mail read.
		if page.HeadSequence == nil {
			feed.address = page.Mailbox.Address
		}
		received := page.Messages
		if !first {
			page.Messages = slices.Concat(collected.Messages, received)
		}
		collected = page
		remaining -= len(received)
		if len(received) == 0 || remaining <= 0 || !page.HasMore {
			return collected, nil
		}
		lastSequence := feed.cursorOf(received[len(received)-1])
		if lastSequence <= afterSequence {
			return collected, nil
		}
		afterSequence = lastSequence
	}
}

// stream emits the stored messages after afterSequence that match the feed,
// then every message that arrives until the context ends. The unread filter
// selects the backlog only: mail that arrives while following is emitted even
// when the hub or the recipient has already marked it read. onMailbox receives
// the mailbox from every response, so a caller sees renames as they happen.
func (feed mailFeed) stream(
	operationContext context.Context,
	afterSequence int64,
	onMailbox func(protocol.AgentMailbox) error,
	emit func(protocol.MailMessage) error,
) error {
	if feed.limit <= 0 || feed.limit > operatorPageLimit {
		feed.limit = operatorPageLimit
	}
	accept := func(page mailPage) error {
		if err := feed.pin(page.Mailbox); err != nil {
			return err
		}
		return onMailbox(page.Mailbox)
	}

	var headSequence *int64
	// Sequences past the frozen head that the drain already emitted.
	emittedPastHead := map[int64]bool{}
	for first := true; ; first = false {
		page, err := feed.read(operationContext, afterSequence, 0)
		if err != nil {
			return err
		}
		if first {
			// Freeze the head so the backlog ends where live traffic begins.
			headSequence = page.HeadSequence
		}
		if err := accept(page); err != nil {
			return err
		}
		advanced, reachedHead := false, false
		for _, message := range page.Messages {
			if message.Sequence <= afterSequence {
				continue
			}
			// Mail past the frozen head arrived during the drain. The hub may
			// already have marked it read, so emit it now, but resume the
			// unfiltered follow from the head: a read arrival between two
			// unread ones is still to come.
			if headSequence != nil && message.Sequence > *headSequence {
				reachedHead = true
				emittedPastHead[message.Sequence] = true
			} else {
				afterSequence = message.Sequence
				advanced = true
			}
			if err := emit(message); err != nil {
				return err
			}
		}
		if reachedHead || !page.HasMore || !advanced {
			break
		}
	}
	// An older hub reports no head. Keep its unread filter so read history
	// after the cursor is not replayed as new mail.
	if headSequence != nil {
		afterSequence = max(afterSequence, *headSequence)
		feed.unreadOnly = false
	}

	for {
		if operationContext.Err() != nil {
			return nil
		}
		startedAt := time.Now()
		page, err := feed.read(operationContext, afterSequence, protocol.MaximumWaitMilliseconds)
		if err != nil {
			if operationContext.Err() != nil {
				return nil
			}
			return err
		}
		if err := accept(page); err != nil {
			return err
		}
		for _, message := range page.Messages {
			if message.Sequence <= afterSequence {
				continue
			}
			afterSequence = message.Sequence
			if emittedPastHead[message.Sequence] {
				delete(emittedPastHead, message.Sequence)
				continue
			}
			if err := emit(message); err != nil {
				return err
			}
		}
		if len(page.Messages) == 0 && time.Since(startedAt) < mailFollowFastResponse {
			select {
			case <-operationContext.Done():
				return nil
			case <-time.After(mailFollowRetryDelay):
			}
		}
	}
}

// writeMailMessage shows number as the message's position, so it can be passed
// back as --after.
func writeMailMessage(output io.Writer, number int64, message protocol.MailMessage) error {
	stateLabel := "read"
	if !message.Read {
		stateLabel = "unread"
	}
	if _, err := fmt.Fprintf(output, "\n[#%d %s | %s | %s -> %s | %s]\n", number, message.ID, stateLabel, message.FromAddress, message.ToAddress, message.CreatedAt); err != nil {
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
  --unread         Show only unread messages (default for tail). With --follow it
                   selects the starting backlog; mail that arrives later is always shown
  --after int      Show messages after this sequence number, as printed after "#".
                   Sent mail has its own numbering (sentSequence with --json)
  --limit int      Maximum messages to return (default %d, at most %d). With --follow,
                   the number of messages per request (at most %d)
  --mark-read      Mark returned inbox messages as read
  --follow         Stream new inbox messages until interrupted (default for tail).
                   With --json, emits one JSON message per line
  --json           Emit JSON

Connection flags (--endpoint, --token, --config, --profile, --tls-ca) match the other operator commands.
`, protocol.DefaultMailReadLimit, protocol.MaximumMailReadLimit, operatorPageLimit)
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

	explicit := map[string]bool{}
	flagSet.Visit(func(visited *flag.Flag) { explicit[visited.Name] = true })
	if tail && explicit["after"] && !explicit["unread"] {
		*unreadOnly = false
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
			return writeMailMessage(standardOutput, message.Sequence, message)
		}
		err := feed.stream(operationContext, *afterSequence, func(protocol.AgentMailbox) error { return nil }, emit)
		if err != nil && operationContext.Err() == nil {
			fmt.Fprintf(standardError, "orchestra mail inbox: %v\n", err)
			return 1
		}
		return 0
	}

	page, err := feed.readBacklog(operationContext, *afterSequence)
	exitCode := 0
	if err != nil {
		fmt.Fprintf(standardError, "orchestra mail inbox: %v\n", suggestSmallerLimit(err))
		if len(page.Messages) == 0 {
			return 1
		}
		exitCode = 1
	}
	result := page.ReadMailResult

	if *connection.asJSON {
		return max(exitCode, writePrettyJSON(standardOutput, standardError, result))
	}
	fmt.Fprintf(standardOutput, "Mailbox: %s (status=%s, unread=%d)\n", result.Mailbox.Address, result.Mailbox.Status, result.Mailbox.UnreadCount)
	if len(result.Messages) == 0 {
		fmt.Fprintln(standardOutput, "No messages.")
		return 0
	}
	for _, message := range result.Messages {
		number := feed.cursorOf(message)
		if number == 0 {
			number = message.Sequence
		}
		_ = writeMailMessage(standardOutput, number, message)
	}
	return exitCode
}

// mailWatchItem is one line of "orchestra mail watch --json" and one item of
// "orchestra mail wait --json".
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
	options, exitCode := parseMailWatchOptions(flagSet, arguments, standardError, lookupEnvironment)
	if options == nil {
		return exitCode
	}
	return streamMailWatch(operationContext, *options, standardOutput, standardError)
}

// mailWatchOptions selects what "mail watch" and "mail wait" report.
type mailWatchOptions struct {
	commandName        string
	connection         operatorConnectionFlags
	address            string
	afterSequence      int64
	afterExplicit      bool
	lobbyAfterSequence int64
	lobbyAfterExplicit bool
}

// parseMailWatchOptions adds the flags both commands share to flagSet and
// parses arguments. Without options, the command exits with the returned code.
func parseMailWatchOptions(
	flagSet *flag.FlagSet,
	arguments []string,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) (*mailWatchOptions, int) {
	options := &mailWatchOptions{commandName: flagSet.Name()}
	options.connection = registerOperatorFlags(flagSet, lookupEnvironment)
	flagSet.Int64Var(&options.afterSequence, "after", 0, "Start with mail after this sequence number")
	flagSet.Int64Var(&options.lobbyAfterSequence, "lobby-after", 0, "Start with lobby mentions after this lobby sequence number")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, 0
		}
		return nil, 2
	}
	if flagSet.NArg() != 1 {
		fmt.Fprintf(standardError, "%s: expected exactly one <address> argument\n", options.commandName)
		return nil, 2
	}
	if options.afterSequence < 0 || options.lobbyAfterSequence < 0 {
		fmt.Fprintf(standardError, "%s: --after and --lobby-after must be greater than or equal to 0\n", options.commandName)
		return nil, 2
	}
	options.address = flagSet.Arg(0)
	flagSet.Visit(func(visited *flag.Flag) {
		switch visited.Name {
		case "after":
			options.afterExplicit = true
		case "lobby-after":
			options.lobbyAfterExplicit = true
		}
	})
	return options, 0
}

func (options mailWatchOptions) mailFeed() mailFeed {
	return mailFeed{
		connection: options.connection,
		address:    options.address,
		box:        "inbox",
		unreadOnly: !options.afterExplicit,
		limit:      operatorPageLimit,
	}
}

// initialLobbyCursor returns the requested lobby cursor, or the current lobby
// head. Fix it before reading the mail backlog so a mention posted meanwhile
// is still reported.
func (options mailWatchOptions) initialLobbyCursor(operationContext context.Context) (int64, error) {
	if options.lobbyAfterExplicit {
		return options.lobbyAfterSequence, nil
	}
	head, err := fetchRoomMessages(
		operationContext, options.connection, protocol.LobbyThreadID,
		roomReadRequestOptions{Channel: protocol.AllRoomChannels, Limit: 1},
	)
	return head.HeadSequence, err
}

func writeMailWatchItem(output io.Writer, item mailWatchItem) error {
	if item.Mail != nil {
		return writeMailMessage(output, item.Mail.Sequence, *item.Mail)
	}
	return writeLobbyEntry(output, *item.Message, false)
}

func streamMailWatch(
	operationContext context.Context,
	options mailWatchOptions,
	standardOutput io.Writer,
	standardError io.Writer,
) int {
	var outputMutex sync.Mutex
	address := options.address
	write := func(item mailWatchItem) error {
		outputMutex.Lock()
		defer outputMutex.Unlock()
		item.Address = address
		if *options.connection.asJSON {
			return writeCompactJSONLine(standardOutput, item)
		}
		return writeMailWatchItem(standardOutput, item)
	}
	fail := func(err error) int {
		if err == nil || operationContext.Err() != nil {
			return 0
		}
		fmt.Fprintf(standardError, "%s: %v\n", options.commandName, err)
		return 1
	}

	lobbyCursor, err := options.initialLobbyCursor(operationContext)
	if err != nil {
		return fail(err)
	}
	lobby := lobbyFeed{
		connection: options.connection,
		options:    roomReadRequestOptions{Channel: protocol.AllRoomChannels},
	}

	watchContext, cancelWatch := context.WithCancel(operationContext)
	defer cancelWatch()
	var followers sync.WaitGroup
	var lobbyFailure error
	var targetsMutex sync.Mutex
	var targets []protocol.ParsedRoomMentions
	lobbyStarted := false
	// Every inbox response refreshes the handles to match, so a rename or a
	// reassigned alias takes effect without restarting the watch.
	followLobby := func(mailbox protocol.AgentMailbox) error {
		current, err := mailWatchMentionTargets(mailbox)
		if err != nil {
			return err
		}
		outputMutex.Lock()
		address = mailbox.Address
		outputMutex.Unlock()
		targetsMutex.Lock()
		targets = current
		targetsMutex.Unlock()
		if lobbyStarted {
			return nil
		}
		lobbyStarted = true
		followers.Go(func() {
			lobbyFailure = lobby.follow(watchContext, lobbyCursor, false, func(batch lobbyBatch) error {
				for _, entry := range batch.messages {
					targetsMutex.Lock()
					matched := mentionsAnyLobbyTarget(entry, targets)
					targetsMutex.Unlock()
					if !matched {
						continue
					}
					if err := write(mailWatchItem{Type: mailWatchItemLobbyMention, Message: &entry}); err != nil {
						return err
					}
				}
				return nil
			})
			if lobbyFailure != nil {
				cancelWatch()
			}
		})
		return nil
	}

	mailFailure := options.mailFeed().stream(watchContext, options.afterSequence, followLobby, func(message protocol.MailMessage) error {
		return write(mailWatchItem{Type: mailWatchItemMail, Mail: &message})
	})
	cancelWatch()
	followers.Wait()
	if lobbyFailure != nil {
		return fail(lobbyFailure)
	}
	return fail(mailFailure)
}

// mailWatchMentionTargets lists the handles a lobby post can use to address
// mailbox: its current handle and the handle of every retained alias.
func mailWatchMentionTargets(mailbox protocol.AgentMailbox) ([]protocol.ParsedRoomMentions, error) {
	handles := []string{mailbox.Handle}
	for _, alias := range mailbox.Aliases {
		if aliasHandle, _, _, ok := protocol.ParseMailAddress(alias); ok && !slices.Contains(handles, aliasHandle) {
			handles = append(handles, aliasHandle)
		}
	}
	targets := make([]protocol.ParsedRoomMentions, 0, len(handles))
	for _, handle := range handles {
		target, err := protocol.ParseRoomMentions("", []string{"@" + handle})
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func mentionsAnyLobbyTarget(entry protocol.RoomMessage, targets []protocol.ParsedRoomMentions) bool {
	mentions, err := protocol.ParseRoomMentions(entry.Body, entry.Mentions)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(targets, func(target protocol.ParsedRoomMentions) bool {
		return matchesLobbyMention(target, mentions)
	})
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
