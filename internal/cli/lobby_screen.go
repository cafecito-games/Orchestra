package cli

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const lobbyScrollback = 500

type lobbyStreamEnd struct{ err error }

func runLobbyScreen(ctx context.Context, input io.Reader, output io.Writer, feed lobbyFeed,
	initial []protocol.RoomMessage, after int64, display terminalDisplay, compact bool,
) error {
	model := &lobbyScreen{
		terminalDisplay: display, messages: initial, scope: feed.description(), compact: compact,
	}
	program := tea.NewProgram(model, tea.WithContext(ctx), tea.WithInput(input),
		tea.WithOutput(output), tea.WithoutSignalHandler())

	// Keep the long poll independent of rendering. Quitting the screen
	// cancels an outstanding request even when the lobby is quiet.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := feed.follow(streamCtx, after, true, func(batch lobbyBatch) error {
			program.Send(batch)
			return nil
		})
		program.Send(lobbyStreamEnd{err})
	}()
	_, err := program.Run()
	cancel()
	<-done
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	return model.err
}

type lobbyViewFilter struct {
	channel, kind, author, search string
	noPresence, pinned            bool
}

func (f lobbyViewFilter) matches(entry protocol.RoomMessage) bool {
	return (!f.pinned || entry.Pinned) && (!f.noPresence || entry.Kind != protocol.RoomMessageKindPresence) &&
		(f.channel == "" || f.channel == protocol.EffectiveRoomChannel(entry.Channel)) &&
		(f.kind == "" || f.kind == entry.Kind) &&
		(f.author == "" || f.author == formatRoomAuthor(entry.Author)) &&
		matchesLobbySearch(entry, f.search)
}

type lobbyScreen struct {
	terminalDisplay
	scope    string
	messages []protocol.RoomMessage
	// Hold a snapshot while paused so eviction never moves the reader.
	paused                 []protocol.RoomMessage
	pending, offset        int
	filter                 lobbyViewFilter
	editing, compact, help bool
	previousSearch         string
	err                    error
}

func (m *lobbyScreen) Init() tea.Cmd { return nil }

func (m *lobbyScreen) entries() []protocol.RoomMessage {
	if m.paused != nil {
		return m.paused
	}
	return m.messages
}

func (m *lobbyScreen) pause() {
	if m.paused == nil {
		m.paused = append([]protocol.RoomMessage{}, m.messages...)
	}
}

func (m *lobbyScreen) resume() {
	m.paused = nil
	m.pending, m.offset = 0, 0
}

func (m *lobbyScreen) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch event := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = max(1, event.Width), max(1, event.Height)
	case lobbyBatch:
		if event.replace {
			m.messages = event.messages
			break
		}
		m.messages = append(m.messages, event.messages...)
		if len(m.messages) > lobbyScrollback {
			m.messages = slices.Delete(m.messages, 0, len(m.messages)-lobbyScrollback)
		}
		if m.paused != nil {
			m.pending += len(event.messages)
		}
	case lobbyStreamEnd:
		m.err = event.err
		return m, tea.Quit
	case tea.PasteMsg:
		if m.editing {
			m.filter.search += terminalLine(event.Content)
		}
	case tea.KeyPressMsg:
		key := event.String()
		if key == "ctrl+c" || (!m.editing && key == "q") {
			return m, tea.Quit
		}
		switch {
		case m.editing:
			m.editSearch(event)
		case m.help:
			m.help = false
		default:
			m.navigate(key)
		}
	}
	return m, nil
}

func (m *lobbyScreen) editSearch(event tea.KeyPressMsg) {
	switch event.String() {
	case "enter":
		m.editing = false
	case "esc":
		m.editing = false
		m.filter.search = m.previousSearch
	case "ctrl+u":
		m.filter.search = ""
	case "backspace":
		_, size := utf8.DecodeLastRuneInString(m.filter.search)
		m.filter.search = m.filter.search[:len(m.filter.search)-size]
	default:
		m.filter.search += terminalText(event.Text)
	}
}

func (m *lobbyScreen) navigate(key string) {
	switch key {
	case "/":
		m.editing = true
		m.previousSearch = m.filter.search
	case "c":
		m.filter.channel = m.cycle(m.filter.channel, func(e protocol.RoomMessage) string {
			return protocol.EffectiveRoomChannel(e.Channel)
		})
	case "k":
		m.filter.kind = m.cycle(m.filter.kind, func(e protocol.RoomMessage) string { return e.Kind })
	case "a":
		m.filter.author = m.cycle(m.filter.author, func(e protocol.RoomMessage) string { return formatRoomAuthor(e.Author) })
	case "i":
		m.filter.pinned = !m.filter.pinned
	case "p":
		m.filter.noPresence = !m.filter.noPresence
	case "esc", "x":
		m.filter = lobbyViewFilter{}
	case "d":
		m.compact = !m.compact
	case "?":
		m.help = true
		return
	case "space":
		if m.paused == nil {
			m.pause()
			return
		}
		m.resume()
	case "end":
		m.resume()
	case "up", "pgup", "home", "down", "pgdown":
		m.scroll(key)
		return
	default:
		return
	}
	m.offset = 0
}

func (m *lobbyScreen) cycle(current string, value func(protocol.RoomMessage) string) string {
	choices := make([]string, 0, len(m.entries()))
	for _, entry := range m.entries() {
		choices = append(choices, value(entry))
	}
	slices.Sort(choices)
	for _, choice := range choices {
		if choice > current {
			return choice
		}
	}
	return ""
}

func (m *lobbyScreen) scroll(key string) {
	m.pause()
	page := m.pageHeight()
	limit := m.offset + 2*page
	if key == "home" {
		limit = -1
	}
	lines, _ := m.rows(limit)
	top := max(0, len(lines)-page)
	switch key {
	case "up":
		m.offset++
	case "down":
		m.offset--
	case "pgup":
		m.offset += page
	case "pgdown":
		m.offset -= page
	case "home":
		m.offset = top
	}
	m.offset = min(top, max(0, m.offset))
}

// Count all matches but only lay out enough of the newest messages to fill
// the viewport. A negative limit requests the full scrollback.
func (m *lobbyScreen) rows(limit int) ([]string, int) {
	var rows []string
	matches := 0
	display := m.withSearch(m.filter.search)
	for _, entry := range slices.Backward(m.entries()) {
		if !m.filter.matches(entry) {
			continue
		}
		matches++
		if limit >= 0 && len(rows) >= limit {
			continue
		}
		if !m.compact && len(rows) > 0 && entry.Kind != protocol.RoomMessageKindPresence {
			rows = append(rows, "")
		}
		lines := strings.Split(display.message(entry, m.compact), "\n")
		for _, line := range slices.Backward(lines) {
			rows = append(rows, line)
		}
	}
	slices.Reverse(rows)
	return rows, matches
}

func (m *lobbyScreen) filters() string {
	var labels []string
	if m.filter.search != "" && !m.editing {
		labels = append(labels, "“"+m.filter.search+"”")
	}
	if m.filter.channel != "" {
		labels = append(labels, "#"+m.filter.channel)
	}
	if m.filter.kind != "" {
		labels = append(labels, m.filter.kind)
	}
	if m.filter.author != "" {
		labels = append(labels, "from "+m.filter.author)
	}
	if m.filter.pinned {
		labels = append(labels, "pinned")
	}
	if m.filter.noPresence {
		labels = append(labels, "no presence")
	}
	if m.scope != "" {
		labels = append(labels, m.scope)
	}
	return terminalLine(strings.Join(labels, "  /  "))
}

func (m *lobbyScreen) pageHeight() int {
	height := m.height - 4
	if m.filters() != "" {
		height--
	}
	return max(1, height)
}

func (m *lobbyScreen) title(matches int) string {
	status := m.paint(success, "● LIVE")
	if m.paused != nil {
		status = m.paint(warning, fmt.Sprintf("Ⅱ PAUSED  +%d", m.pending))
	}
	left := "  " + m.paint(accent, "Lobby") + "   " + status
	if m.width >= 65 {
		left = "  " + m.paint(strong, "Orchestra") + m.paint(muted, "  /") + left
	}
	count := fmt.Sprintf("%d of %d", matches, len(m.entries()))
	if m.compact {
		count = "compact  ·  " + count
	}
	padding := m.width - ansi.StringWidth(left) - ansi.StringWidth(count) - 2
	if padding < 2 {
		return left
	}
	return left + strings.Repeat(" ", padding) + m.paint(muted, count)
}

func (m *lobbyScreen) footer() string {
	if m.editing {
		text := m.filter.search
		if extra := ansi.StringWidth(text) - max(1, m.width-7); extra > 0 {
			text = ansi.TruncateLeft(text, extra, "…")
		}
		return "  " + m.paint(accent, "/ ") + text + m.paint(accent, "▏")
	}
	if m.help {
		return "  Press any key to return"
	}
	pause := "pause"
	if m.paused != nil {
		pause = "resume"
	}
	hints := []string{"/ search", "c channel", "k kind", "a author", "p presence", "space " + pause, "? keys", "q quit"}
	if m.width < 87 {
		hints = []string{"/ search", "c channel", "k kind", "p presence", "space " + pause, "? keys", "q quit"}
	}
	if m.width < 77 {
		hints = []string{"/ search", "space " + pause, "? keys", "q quit"}
	}
	if m.width < 44 {
		hints = []string{"/ find", "? keys", "q quit"}
	}
	for i, hint := range hints {
		key, action, _ := strings.Cut(hint, " ")
		hints[i] = m.paint(accent, key) + " " + action
	}
	return "  " + strings.Join(hints, "   ")
}

func (m *lobbyScreen) View() tea.View {
	height := m.pageHeight()
	rows, matches := m.rows(height + m.offset)
	end := max(height, len(rows)-m.offset)
	rows = rows[max(0, end-height):min(end, len(rows))]
	if matches == 0 {
		rows = []string{"  Waiting for lobby activity…"}
		if m.filter != (lobbyViewFilter{}) {
			rows = []string{"  No matches. Press Esc to clear the view filters."}
		}
	}
	if m.help {
		rows = []string{
			"  " + m.paint(strong, "Lobby shortcuts"),
			"  /           Search · Enter to keep",
			"  c / k / a   Cycle channel / kind / author",
			"  p / i       Toggle presence / pins only",
			"  Esc / x     Clear view filters",
			"  d           Toggle one-line previews",
			"  Space       Pause or resume the feed",
			"  ↑ ↓         Scroll · PgUp / PgDn for pages",
			"  Home / End  Oldest entry / resume live",
			"  q / Ctrl+C  Quit",
		}
	}
	lines := []string{m.title(matches)}
	if filters := m.filters(); filters != "" {
		lines = append(lines, "  "+m.paint(muted, "Filters  ")+filters)
	}
	lines = append(lines, m.rule())
	lines = append(lines, rows[:min(height, len(rows))]...)
	for len(lines) < m.height-2 {
		lines = append(lines, "")
	}
	lines = append(lines, m.rule(), m.footer())
	if m.height < len(lines) {
		lines = lines[len(lines)-m.height:]
	}
	for i, line := range lines {
		lines[i] = ansi.Truncate(line, m.width, "…")
	}
	view := tea.NewView(strings.Join(lines, "\n"))
	view.AltScreen = true
	return view
}
