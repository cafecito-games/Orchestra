package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const mailWaitCommand = "orchestra mail wait"

// Lobby bodies share the mail body's size limit and JSON expansion, so the same
// page size keeps a response within the operator client's limit.
const mailWaitLobbyPageLimit = mailFollowPageLimit

// mailWaitResult is the output of "orchestra mail wait --json".
type mailWaitResult struct {
	Address string          `json:"address"`
	Items   []mailWatchItem `json:"items"`
	// NextAfter is omitted when the hub predates the inbox head and nothing
	// arrived. Without it the next wait starts with unread mail again.
	NextAfter      *int64 `json:"nextAfter,omitempty"`
	NextLobbyAfter int64  `json:"nextLobbyAfter"`
	TimedOut       bool   `json:"timedOut"`
}

func printMailWaitUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage: orchestra mail wait <address> [flags]

Block until direct mail or a lobby post that mentions the mailbox's handle, a
retained alias or @all is ready, print everything that is ready, and exit 0.
Use it as a background command in a harness that is notified when a command
exits. Starts with unread mail and with lobby posts made after the command
starts. Nothing is marked read.

The output includes the cursors for the next wait. Pass them back as --after
and --lobby-after so nothing is missed or repeated between waits.

With --json, emits one object:
  {"address":"...","items":[...],"nextAfter":N,"nextLobbyAfter":M,"timedOut":false}
Each item has the same shape as a line of "orchestra mail watch --json".

Flags:
  --after int          Start with mail after this sequence number instead of unread mail
  --lobby-after int    Start with lobby mentions after this lobby sequence number
  --timeout duration   Maximum time to wait; exits 124 when it expires (default 0, wait indefinitely)
  --follow             Stream arrivals until interrupted, like "orchestra mail watch"
  --json               Emit JSON (one object per line with --follow)

Connection flags (--endpoint, --token, --config, --profile, --tls-ca) match the other operator commands.
`)
}

func runMailWait(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if hasHelpFlag(arguments) {
		printMailWaitUsage(standardOutput)
		return 0
	}
	flagSet := flag.NewFlagSet(mailWaitCommand, flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	flagSet.Usage = func() { printMailWaitUsage(standardError) }
	timeout := flagSet.Duration("timeout", 0, "Maximum time to wait (0 waits indefinitely)")
	follow := flagSet.Bool("follow", false, "Stream arrivals until interrupted")
	options, exitCode := parseMailWatchOptions(flagSet, arguments, standardError, lookupEnvironment)
	if options == nil {
		return exitCode
	}
	if *timeout < 0 {
		fmt.Fprintf(standardError, "%s: --timeout must be greater than or equal to 0\n", mailWaitCommand)
		return 2
	}
	if *follow {
		if *timeout > 0 {
			fmt.Fprintf(standardError, "%s: --timeout cannot be combined with --follow\n", mailWaitCommand)
			return 2
		}
		return streamMailWatch(operationContext, *options, standardOutput, standardError)
	}

	result, err := waitForMailWatchItems(operationContext, *options, *timeout)
	if operationContext.Err() != nil {
		return roomWaitCanceledExitCode
	}
	if err != nil {
		fmt.Fprintf(standardError, "%s: %v\n", mailWaitCommand, err)
		return 1
	}
	if *options.connection.asJSON {
		if writeCode := writePrettyJSON(standardOutput, standardError, result); writeCode != 0 {
			return writeCode
		}
	} else if err := writeMailWaitText(standardOutput, result); err != nil {
		fmt.Fprintf(standardError, "%s: %v\n", mailWaitCommand, err)
		return 1
	}
	if result.TimedOut {
		if !*options.connection.asJSON {
			fmt.Fprintf(standardError, "Timed out waiting for mail or lobby mentions for %s\n", result.Address)
		}
		return roomWaitTimeoutExitCode
	}
	return 0
}

func writeMailWaitText(output io.Writer, result mailWaitResult) error {
	for _, item := range result.Items {
		if err := writeMailWatchItem(output, item); err != nil {
			return err
		}
	}
	next := mailWaitCommand + " " + result.Address
	if result.NextAfter != nil {
		next += fmt.Sprintf(" --after %d", *result.NextAfter)
	}
	_, err := fmt.Fprintf(output, "Next: %s --lobby-after %d\n", next, result.NextLobbyAfter)
	return err
}

// waitForMailWatchItems returns everything that is ready for the mailbox,
// waiting for the first arrival when nothing is. A zero timeout waits until
// the context ends.
func waitForMailWatchItems(
	operationContext context.Context,
	options mailWatchOptions,
	timeout time.Duration,
) (mailWaitResult, error) {
	waitContext := operationContext
	if timeout > 0 {
		boundedContext, cancel := context.WithTimeout(operationContext, timeout)
		defer cancel()
		waitContext = boundedContext
	}
	lobbyCursor, err := options.initialLobbyCursor(operationContext)
	if err != nil {
		return mailWaitResult{}, err
	}
	collector := mailWaitCollector{
		mail:            options.mailFeed(),
		mailCursor:      options.afterSequence,
		mailCursorKnown: options.afterExplicit,
		lobbyCursor:     lobbyCursor,
	}
	for {
		// Read the clock before collecting so the last collection covers
		// everything that arrived within the timeout.
		expired := waitContext.Err() != nil
		items, err := collector.collect(operationContext)
		if err != nil {
			return mailWaitResult{}, err
		}
		if len(items) > 0 || expired {
			result := mailWaitResult{
				Address:        collector.mailbox.Address,
				Items:          items,
				NextLobbyAfter: collector.lobbyCursor,
				TimedOut:       len(items) == 0,
			}
			if collector.mailCursorKnown {
				result.NextAfter = &collector.mailCursor
			}
			return result, nil
		}
		if err := collector.waitForActivity(waitContext); err != nil {
			return mailWaitResult{}, err
		}
	}
}

type mailWaitCollector struct {
	mail            mailFeed
	mailbox         protocol.AgentMailbox
	mailCursor      int64
	mailCursorKnown bool
	lobbyCursor     int64
}

// collect returns the mail and lobby mentions that are ready now and moves
// both cursors past everything it examined.
func (collector *mailWaitCollector) collect(operationContext context.Context) ([]mailWatchItem, error) {
	// The inbox response carries the mailbox's handles. Read it after the lobby
	// so a post that uses a new handle is never matched against older ones.
	posts, err := collector.collectLobbyPosts(operationContext)
	if err != nil {
		return nil, err
	}
	messages, err := collector.collectMail(operationContext)
	if err != nil {
		return nil, err
	}
	targets, err := mailWatchMentionTargets(collector.mailbox)
	if err != nil {
		return nil, err
	}

	items := make([]mailWatchItem, 0, len(messages))
	for index := range messages {
		items = append(items, mailWatchItem{
			Type: mailWatchItemMail, Address: collector.mailbox.Address, Mail: &messages[index],
		})
	}
	for index := range posts {
		if mentionsAnyLobbyTarget(posts[index], targets) {
			items = append(items, mailWatchItem{
				Type: mailWatchItemLobbyMention, Address: collector.mailbox.Address, Message: &posts[index],
			})
		}
	}
	return items, nil
}

func (collector *mailWaitCollector) collectLobbyPosts(operationContext context.Context) ([]protocol.RoomMessage, error) {
	var posts []protocol.RoomMessage
	for {
		page, err := collector.readLobby(operationContext, 0)
		if err != nil {
			return nil, err
		}
		posts = append(posts, page.Messages...)
		if page.ThroughSequence <= collector.lobbyCursor {
			return posts, nil
		}
		collector.lobbyCursor = page.ThroughSequence
		if page.ThroughSequence >= page.HeadSequence {
			return posts, nil
		}
	}
}

func (collector *mailWaitCollector) readLobby(
	operationContext context.Context,
	waitMilliseconds int,
) (orchestrator.WaitRoomResult, error) {
	return fetchRoomWaitSlice(
		operationContext, collector.mail.connection, protocol.LobbyThreadID,
		true, collector.lobbyCursor, "", protocol.AllRoomChannels, nil, nil, "", mailWaitLobbyPageLimit, waitMilliseconds,
	)
}

func (collector *mailWaitCollector) collectMail(operationContext context.Context) ([]protocol.MailMessage, error) {
	var messages []protocol.MailMessage
	var headSequence *int64
	for first := true; ; first = false {
		page, err := collector.mail.read(operationContext, collector.mailCursor, 0)
		if err != nil {
			return nil, err
		}
		if err := collector.mail.pin(page.Mailbox); err != nil {
			return nil, err
		}
		collector.mailbox = page.Mailbox
		if first {
			headSequence = page.HeadSequence
		}
		advanced, reachedHead := false, false
		for _, message := range page.Messages {
			if message.Sequence <= collector.mailCursor {
				continue
			}
			// The unread filter can skip mail that was read on arrival. Leave
			// everything past the first head to the next, unfiltered read.
			if headSequence != nil && message.Sequence > *headSequence {
				reachedHead = true
				break
			}
			collector.mailCursor = message.Sequence
			collector.mailCursorKnown = true
			advanced = true
			messages = append(messages, message)
		}
		if reachedHead || !page.HasMore || !advanced {
			break
		}
	}
	// Without a head the unread filter stays on, or read history after the
	// cursor would be reported as new mail.
	if headSequence != nil {
		collector.mailCursor = max(collector.mailCursor, *headSequence)
		collector.mailCursorKnown = true
		collector.mail.unreadOnly = false
	}
	return messages, nil
}

// waitForActivity blocks until either source may have something to collect,
// the hub's poll limit passes, or the context ends. It consumes nothing.
func (collector *mailWaitCollector) waitForActivity(waitContext context.Context) error {
	pollContext, cancelPolls := context.WithCancel(waitContext)
	defer cancelPolls()
	polls := []func() error{
		func() error {
			startedAt := time.Now()
			page, err := collector.mail.read(pollContext, collector.mailCursor, protocol.MaximumWaitMilliseconds)
			if err == nil && len(page.Messages) == 0 && time.Since(startedAt) < mailFollowFastResponse {
				select {
				case <-pollContext.Done():
				case <-time.After(mailFollowRetryDelay):
				}
			}
			return err
		},
		func() error {
			_, err := collector.readLobby(pollContext, protocol.MaximumWaitMilliseconds)
			return err
		},
	}
	finished := make(chan error, len(polls))
	for _, poll := range polls {
		go func() {
			err := poll()
			// The other poll finishing, the timeout or an interrupt ended this one.
			if pollContext.Err() != nil {
				err = nil
			}
			finished <- err
		}()
	}
	firstErr := <-finished
	cancelPolls()
	return errors.Join(firstErr, <-finished)
}
