package cli

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/charmbracelet/x/ansi"
	"github.com/charmbracelet/x/term"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

type terminalDisplay struct {
	width, height int
	color         bool
	highlight     *regexp.Regexp
}

func isTerminal(stream any) bool {
	file, ok := stream.(*os.File)
	return ok && term.IsTerminal(file.Fd())
}

// A zero width selects the original, pipe-friendly text format.
func newTerminalDisplay(output io.Writer, lookup func(string) (string, bool)) terminalDisplay {
	name, _ := lookup("TERM")
	if strings.EqualFold(strings.TrimSpace(name), "dumb") || !isTerminal(output) {
		return terminalDisplay{}
	}
	width, height, _ := term.GetSize(output.(*os.File).Fd())
	if width <= 0 || height <= 0 {
		width, height = 80, 24
	}
	noColor, _ := lookup("NO_COLOR")
	return terminalDisplay{width: width, height: height, color: noColor == ""}
}

const (
	muted   = "2"
	strong  = "1"
	accent  = "1;36"
	success = "1;32"
	warning = "1;33"
	alert   = "1;31"
)

func (d terminalDisplay) paint(style, text string) string {
	if !d.color || text == "" {
		return text
	}
	return "\x1b[" + style + "m" + text + ansi.ResetStyle
}

// Only the renderer may control the terminal. Keep line breaks in message
// bodies, including code, but never let a peer move the cursor or set a title.
func terminalText(value string) string {
	value = strings.ReplaceAll(value, "\r\n", "\n")
	value = strings.ReplaceAll(value, "\t", "    ")
	return strings.Map(func(r rune) rune {
		if r == '\n' {
			return r
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return -1
		}
		return r
	}, value)
}

func terminalLine(value string) string {
	return strings.Join(strings.Fields(terminalText(value)), " ")
}

func (d terminalDisplay) heading(title, detail string) string {
	line := "  " + d.paint(accent, terminalLine(title))
	if detail != "" {
		line += "  " + d.paint(muted, terminalLine(detail))
	}
	return ansi.Truncate(line, d.width, "…") + "\n" + d.rule()
}

func (d terminalDisplay) rule() string {
	return d.paint(muted, strings.Repeat("─", max(0, d.width)))
}

func (d terminalDisplay) withSearch(search string) terminalDisplay {
	if d.color && search != "" {
		d.highlight, _ = regexp.Compile("(?i)" + regexp.QuoteMeta(search))
	}
	return d
}

func (d terminalDisplay) highlightText(text string) string {
	if d.highlight == nil {
		return text
	}
	return d.highlight.ReplaceAllStringFunc(text, func(match string) string {
		return d.paint("1;7", match)
	})
}

func (d terminalDisplay) wrap(prefix, text string) string {
	width := max(1, d.width-ansi.StringWidth(prefix)-1)
	wrapped := ansi.Wrap(terminalText(text), width, "")
	return prefix + strings.ReplaceAll(d.highlightText(wrapped), "\n", "\n"+prefix)
}

func messageStyle(entry protocol.RoomMessage) (string, string) {
	switch entry.Kind {
	case "question":
		return "?", warning
	case "gotcha":
		return "!", alert
	case "answer":
		return "✓", success
	case "decision", "contract":
		return "◆", accent
	case protocol.RoomMessageKindPresence:
		if entry.Labels["event"] == "leave" {
			return "−", muted
		}
		return "+", muted
	default:
		return "●", strong
	}
}

func (d terminalDisplay) message(entry protocol.RoomMessage, compact bool) string {
	clock := "--:--"
	if created, ok := protocol.ParseTimestamp(entry.CreatedAt); ok {
		local := created.Local()
		clock = local.Format("15:04")
		if d.width >= 76 {
			clock = local.Format("15:04:05")
			if local.Format(time.DateOnly) != time.Now().Format(time.DateOnly) {
				clock = local.Format("02 Jan 15:04")
			}
		}
	}
	mark, style := messageStyle(entry)
	prefix := "  " + d.paint(muted, clock) + "  " + d.paint(style, mark) + "  "
	if d.width < 38 || (compact && d.width < 60) {
		prefix = " " + d.paint(style, mark) + " "
	}
	pin := ""
	if entry.Pinned {
		pin = d.paint(warning, "PIN") + "  "
	}
	sequence := fmt.Sprintf("#%d", entry.Sequence)
	body := formatRoomMessageBody(entry, 0)
	if entry.Kind == protocol.RoomMessageKindPresence {
		return ansi.Truncate(prefix+pin+d.paint(muted, terminalLine(body)+"  ·  "+sequence), d.width, "…")
	}
	channel := terminalLine(protocol.EffectiveRoomChannel(entry.Channel))
	author := terminalLine(formatRoomAuthor(entry.Author))
	kind := terminalLine(entry.Kind)
	if compact {
		preview := d.highlightText(terminalLine(entry.Topic + " " + body))
		name := d.paint(strong, ansi.Truncate(author, max(5, d.width/5), "…"))
		label := prefix + pin + name + "  "
		if d.width >= 60 {
			label += d.paint(accent, ansi.Truncate("#"+channel, d.width/6, "…")) + "  "
		}
		if d.width >= 84 {
			label += d.paint(style, kind) + "  " + d.paint(muted, sequence) + "  "
		}
		return ansi.Truncate(label+preview, d.width, "…")
	}
	details := "  " + sequence
	if entry.ReplyToSequence != nil {
		details += fmt.Sprintf("  ↳ #%d", *entry.ReplyToSequence)
	}
	if entry.SupersedesSequence != nil {
		details += fmt.Sprintf("  replaces #%d", *entry.SupersedesSequence)
	}
	indent := strings.Repeat(" ", ansi.StringWidth(prefix)-3) + d.paint(muted, "│") + "  "
	header := prefix + pin + d.paint(strong, author) + "  " + d.paint(accent, "#"+channel) +
		"  " + d.paint(style, kind) + d.paint(muted, details)
	if ansi.StringWidth(header) > d.width {
		metadata := d.wrap(indent, ansi.Strip(pin)+author+"  #"+channel+"  "+kind+details)
		header = prefix + strings.TrimPrefix(metadata, indent)
	}
	lines := []string{header}
	if topic := terminalLine(entry.Topic); topic != "" {
		lines = append(lines, d.wrap(indent, topic))
	}
	lines = append(lines, d.wrap(indent, body))
	var extra []string
	for _, mention := range entry.Mentions {
		if !strings.Contains(body, mention) {
			extra = append(extra, terminalLine(mention))
		}
	}
	if len(extra) > 0 {
		lines = append(lines, d.wrap(indent, "→ "+strings.Join(extra, " ")))
	}
	return strings.Join(lines, "\n")
}

func (d terminalDisplay) roster(members []protocol.AgentMailbox) string {
	lines := []string{d.heading("Lobby members", strconv.Itoa(len(members)))}
	for _, member := range members {
		style := muted
		switch member.Status {
		case "online", "idle":
			style = success
		case "busy":
			style = warning
		}
		address := terminalLine(member.Address)
		status := terminalLine(member.Status)
		first := "  " + d.paint(style, "●") + "  " + d.paint(strong, address) + "  " + d.paint(style, status)
		if ansi.StringWidth(first) > d.width {
			first = d.wrap("  ", address+"  "+status)
		}
		lines = append(lines, first)
		var meta []string
		for _, field := range []string{member.Harness, member.Repository, member.Branch} {
			if field != "" {
				meta = append(meta, terminalLine(field))
			}
		}
		if len(member.Channels) > 0 {
			meta = append(meta, "#"+terminalLine(strings.Join(member.Channels, "  #")))
		}
		if len(meta) > 0 {
			lines = append(lines, d.paint(muted, d.wrap("     ", strings.Join(meta, "  ·  "))))
		}
		if member.Summary != "" {
			lines = append(lines, d.wrap("     ", terminalLine(member.Summary)))
		}
	}
	return strings.Join(lines, "\n")
}

func (d terminalDisplay) writeRoomActivity(output io.Writer, messages []protocol.RoomMessage, events []protocol.TaskEventEntry) error {
	for _, entry := range messages {
		if _, err := fmt.Fprintln(output, d.message(entry, false)); err != nil {
			return err
		}
	}
	for _, event := range events {
		text := fmt.Sprintf("%s  %s  #%d  %s", event.OccurredAt, event.Type, event.Sequence, event.Summary)
		if _, err := fmt.Fprintln(output, d.paint(muted, d.wrap("  ", text))); err != nil {
			return err
		}
	}
	return nil
}

// Usage strings use two spaces between a command or flag and its description.
func (d terminalDisplay) writeUsage(output io.Writer, usage string) {
	if d.width == 0 {
		fmt.Fprint(output, usage)
		return
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(usage, "\n"), "\n") {
		label, rest, columns := strings.Cut(strings.TrimLeft(line, " "), "  ")
		switch {
		case line == "":
			fmt.Fprintln(output)
		case !strings.HasPrefix(line, " "):
			fmt.Fprintln(output, d.paint(strong, line))
		case columns && d.width > 40:
			text := strings.TrimLeft(rest, " ")
			column := len(line) - len(text)
			prefix := "  " + d.paint(accent, label) + strings.Repeat(" ", column-len(label)-2)
			wrapped := ansi.Wrap(text, d.width-column, "")
			fmt.Fprintln(output, prefix+strings.ReplaceAll(wrapped, "\n", "\n"+strings.Repeat(" ", column)))
		default:
			fmt.Fprintln(output, d.wrap("  ", strings.TrimSpace(line)))
		}
	}
}

func (d terminalDisplay) status(status protocol.StatusResponse) string {
	approvals := d.wrap("  ", fmt.Sprintf("Pending approvals  %d", status.PendingApprovals))
	if status.PendingApprovals > 0 {
		approvals = d.paint(warning, approvals)
	}
	workload := fmt.Sprintf("%d open threads  ·  %d active instances  ·  %d active runs",
		status.OpenThreads, status.ActiveInstances, status.ActiveRuns)
	if ansi.StringWidth(workload)+2 > d.width {
		workload = strings.ReplaceAll(workload, "  ·  ", "\n")
	}
	lines := []string{
		d.heading("Orchestra Master", status.Version+"  ·  protocol v"+status.ProtocolVersion),
		d.wrap("  ", "Started  "+terminalLine(status.StartedAt)),
		d.wrap("  ", workload),
		d.wrap("  ", fmt.Sprintf("Tasks  %d running  ·  %d ready", status.RunningTasks, status.ReadyTasks)),
		approvals,
		"",
		d.heading("Nodes", fmt.Sprintf("%d of %d connected", status.ConnectedNodes, status.TotalNodes)),
	}
	for _, node := range status.Nodes {
		style := muted
		if node.Status == "online" {
			style = success
		}
		name := terminalLine(defaultIfEmpty(node.Name, node.ID))
		if name != node.ID {
			name += "  ·  " + terminalLine(node.ID)
		}
		details := fmt.Sprintf("%d/%d runs  ·  %s", node.ActiveRuns, node.Concurrency, terminalLine(nodeHarnessNames(node)))
		lines = append(lines,
			d.wrap("  "+d.paint(style, "●")+"  ", name+"  ·  "+terminalLine(node.Status)),
			d.paint(muted, d.wrap("     ", details)),
		)
	}
	return strings.Join(lines, "\n")
}
