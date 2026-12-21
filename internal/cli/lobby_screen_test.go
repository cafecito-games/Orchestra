package cli

import (
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestLobbyScreenControls(t *testing.T) {
	m := lobbyScreen{
		terminalDisplay: terminalDisplay{width: 90, height: 20},
		messages: []protocol.RoomMessage{
			{Sequence: 1, Kind: "presence", Body: "alpha joined"},
			{Sequence: 2, Kind: "question", Channel: "dev", Author: protocol.RoomAuthor{Kind: "task", Handle: "alpha"}, Body: "Ship today?", Pinned: true},
			{Sequence: 3, Kind: "answer", Author: protocol.RoomAuthor{Kind: "operator"}, Body: "Tomorrow"},
		},
	}
	press := func(code rune) {
		key := tea.KeyPressMsg{Code: code}
		if code >= ' ' && code < 127 {
			key.Text = string(code)
		}
		m.Update(key)
	}
	view := func() string { return m.View().Content }
	assert.Contains(t, view(), "3 of 3")
	press('p')
	assert.NotContains(t, view(), "alpha joined")
	press('c')
	assert.Contains(t, view(), "#dev")
	assert.NotContains(t, view(), "Tomorrow")
	press('x')
	press('i')
	assert.Contains(t, view(), "PIN")
	assert.Contains(t, view(), "1 of 3")
	press(tea.KeyEscape)
	press('/')
	m.Update(tea.PasteMsg{Content: "shiP✓"})
	press(tea.KeyBackspace)
	assert.Contains(t, view(), "Ship today?")
	assert.NotContains(t, view(), "Tomorrow")
	press(tea.KeyEnter)
	press('/')
	press('q')
	assert.Contains(t, view(), "No matches")
	press(tea.KeyEscape)
	assert.Equal(t, "shiP", m.filter.search)
	press(tea.KeyEscape)
	press('d')
	assert.Contains(t, view(), "compact")
	press(' ')
	m.Update(lobbyBatch{messages: []protocol.RoomMessage{{Sequence: 4, Body: "Arrived while paused"}}})
	assert.Contains(t, view(), "PAUSED  +1")
	assert.NotContains(t, view(), "Arrived while paused")
	press(' ')
	assert.Contains(t, view(), "Arrived while paused")
	press('?')
	assert.Contains(t, view(), "Lobby shortcuts")
	_, cmd := m.Update(tea.KeyPressMsg{Code: 'q', Text: "q"})
	require.NotNil(t, cmd)
	assert.IsType(t, tea.QuitMsg{}, cmd())
}

func TestLobbyScreenScrollbackAndResize(t *testing.T) {
	m := lobbyScreen{terminalDisplay: terminalDisplay{width: 80, height: 10}, compact: true}
	m.Update(lobbyBatch{messages: []protocol.RoomMessage{{Sequence: 1, Body: "first"}}})
	m.navigate("home")
	batch := make([]protocol.RoomMessage, lobbyScrollback+5)
	for i := range batch {
		batch[i] = protocol.RoomMessage{Sequence: int64(i + 2), Kind: "finding", Body: "line"}
	}
	batch[len(batch)-1].Body = "latest"
	m.Update(lobbyBatch{messages: batch})
	require.Len(t, m.messages, lobbyScrollback)
	assert.Contains(t, m.View().Content, "first")
	m.navigate("end")
	assert.Contains(t, m.View().Content, "latest")
	m.navigate("pgup")
	assert.NotContains(t, m.View().Content, "latest")
	m.navigate("home")
	assert.Contains(t, m.View().Content, "PAUSED")
	for _, size := range []tea.WindowSizeMsg{{Width: 100, Height: 30}, {Width: 38, Height: 10}, {Width: 12, Height: 2}} {
		m.Update(size)
		lines := strings.Split(m.View().Content, "\n")
		require.Len(t, lines, size.Height)
		for _, line := range lines {
			assert.LessOrEqual(t, ansi.StringWidth(line), size.Width)
		}
	}
}

func TestTerminalMessageRendering(t *testing.T) {
	reply := int64(17)
	message := protocol.RoomMessage{
		Sequence: 42, Kind: "answer", Channel: "ops", Pinned: true,
		Author: protocol.RoomAuthor{Kind: "task", Handle: "builder", PrincipalID: "alex"},
		Body:   "Hello 世界\n    code\x1b[2J\a\r\u202e\n" + strings.Repeat("東京", 30),
		Topic:  "Release", ReplyToSequence: &reply, Mentions: []string{"@alpha"},
	}
	for _, width := range []int{32, 48, 90} {
		d := terminalDisplay{width: width}
		plain := d.message(message, false)
		assert.True(t, utf8.ValidString(plain))
		assert.NotContains(t, plain, "\x1b")
		assert.NotContains(t, plain, "\u202e")
		for _, part := range []string{"PIN", "#42", "builder", "alex", "#ops", "answer", "#17", "Release", "Hello 世界", "    code", "@alpha"} {
			assert.Contains(t, plain, part)
		}
		assert.Equal(t, 30, strings.Count(plain, "東"))
		d.color = true
		styled := d.withSearch("hello").message(message, false)
		assert.Contains(t, styled, "\x1b[1;7mHello")
		assert.Equal(t, plain, ansi.Strip(styled))
		for line := range strings.SplitSeq(styled, "\n") {
			assert.LessOrEqual(t, ansi.StringWidth(line), width)
		}
		compact := d.message(message, true)
		assert.NotContains(t, compact, "\n")
		assert.LessOrEqual(t, ansi.StringWidth(compact), width)
	}
}

func testLobbyFeed(t *testing.T, handler http.HandlerFunc) lobbyFeed {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	flags := flag.NewFlagSet("lobby", flag.ContinueOnError)
	connection := registerOperatorFlags(flags, func(key string) (string, bool) {
		if key == "ORCHESTRA_ENDPOINT" {
			return server.URL, true
		}
		return "", false
	})
	return lobbyFeed{connection: connection}
}

func TestLobbyHistorySparsePagesAndConcurrentPosts(t *testing.T) {
	feed := testLobbyFeed(t, func(w http.ResponseWriter, req *http.Request) {
		result := orchestrator.ReadRoomResult{HeadSequence: 1000, ThroughSequence: 1000}
		switch after := req.URL.Query().Get("after"); after {
		case "":
			result.Messages = []protocol.RoomMessage{{Sequence: 2, Pinned: true}, {Sequence: 3}}
			result.ThroughSequence, result.HasMore = 3, true
		case "800":
			result.Messages = []protocol.RoomMessage{{Sequence: 999, Pinned: true}}
		case "3":
			result.Messages = []protocol.RoomMessage{{Sequence: 722, Pinned: true}, {Sequence: 999, Pinned: true}, {Sequence: 1001, Pinned: true}}
			result.HeadSequence, result.ThroughSequence = 1001, 1001
		default:
			t.Errorf("unexpected after=%s", after)
		}
		_ = json.NewEncoder(w).Encode(result)
	})
	feed.filter.pinned = true
	result, err := feed.read(t.Context(), true, 2)
	require.NoError(t, err)
	require.Len(t, result.Messages, 2)
	assert.Equal(t, int64(722), result.Messages[0].Sequence)
	assert.Equal(t, int64(999), result.Messages[1].Sequence)
	assert.Equal(t, int64(1000), result.ThroughSequence)
}

func TestLobbyFollowRefreshesPinnedHistory(t *testing.T) {
	feed := testLobbyFeed(t, func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/wait") {
			assert.Empty(t, req.URL.Query().Get("kind"))
			_ = json.NewEncoder(w).Encode(orchestrator.WaitRoomResult{
				ThroughSequence: 9, Events: []protocol.TaskEventEntry{{Type: "lobby.history_changed"}},
			})
			return
		}
		assert.Equal(t, "decision", req.URL.Query().Get("kind"))
		_ = json.NewEncoder(w).Encode(orchestrator.ReadRoomResult{
			HeadSequence: 9, ThroughSequence: 9, Messages: []protocol.RoomMessage{{Sequence: 4, Pinned: true, Kind: "decision"}},
		})
	})
	feed.options.Kinds = []string{"decision"}
	feed.filter.pinned = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := feed.follow(ctx, 9, true, func(batch lobbyBatch) error {
		defer cancel()
		assert.True(t, batch.replace)
		require.Len(t, batch.messages, 1)
		assert.Equal(t, int64(4), batch.messages[0].Sequence)
		return nil
	})
	require.NoError(t, err)
}

func TestOperatorTerminalLayouts(t *testing.T) {
	display := terminalDisplay{width: 48, color: true}
	status := display.status(protocol.StatusResponse{
		Version: "1.2.3", ProtocolVersion: "1", PendingApprovals: 2, ActiveRuns: 4,
		ConnectedNodes: 1, TotalNodes: 2,
		Nodes: []protocol.ComputeNode{{
			ID: "node-1", Name: "Alpine", Status: "online", ActiveRuns: 4, Concurrency: 8,
			Harnesses: []protocol.HarnessProfile{{ID: "codex", Available: true}, {ID: "offline"}},
		}},
	})
	for _, value := range []string{"1.2.3", "4 active runs", "Pending approvals  2", "node-1", "Alpine", "4/8 runs", "codex"} {
		assert.Contains(t, status, value)
	}
	assert.NotContains(t, status, "offline")
	roster := display.roster([]protocol.AgentMailbox{{
		Address: "atlas@box", Status: "idle", Channels: []string{"ops"}, Summary: "Reviewing CLI",
		Harness: "claude", Branch: "feat/lobby", Repository: "orchestra",
	}})
	for _, value := range []string{"atlas@box", "idle", "#ops", "Reviewing CLI", "claude", "feat/lobby", "orchestra"} {
		assert.Contains(t, roster, value)
	}
	for line := range strings.SplitSeq(status+"\n"+roster, "\n") {
		assert.LessOrEqual(t, ansi.StringWidth(line), display.width)
	}
}
