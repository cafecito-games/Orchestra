package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func contractTestRepo(t *testing.T, name string) (string, func(...string) string) {
	t.Helper()
	git, err := workspace.FindGit()
	require.NoError(t, err)
	dir := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.Mkdir(dir, 0o700))
	run := func(args ...string) string {
		t.Helper()
		out, err := git.Run(t.Context(), dir, args...)
		require.NoError(t, err, "git %v", args)
		return strings.TrimSpace(string(out))
	}
	run("init", "-b", "main")
	run("config", "user.name", "Orchestra Test")
	run("config", "user.email", "test@orchestra.local")
	run("config", "commit.gpgSign", "false")
	run("commit", "--allow-empty", "-m", "Initial")
	run("remote", "add", "origin", "git@github.com:cafecito-games/Uzir.git")
	return dir, run
}

func TestIssueBranchAnnouncements(t *testing.T) {
	for _, tc := range []struct{ checkout, channel string }{
		{"Uzir", "uzir"},
		{"foo.js", "main"},
	} {
		t.Run(tc.checkout, func(t *testing.T) {
			dir, run := contractTestRepo(t, tc.checkout)
			worktree := filepath.Join(t.TempDir(), "work")
			run("worktree", "add", "-b", "issue-7575", worktree)
			git, err := workspace.FindGit()
			require.NoError(t, err)
			db, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer db.Close()
			service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: db, Token: "test-token", Mode: orchestrator.ServiceModeRelay})
			require.NoError(t, err)
			defer service.Close()
			server := httptest.NewServer(service.Handler())
			defer server.Close()
			bridge := NewBridge(Configuration{
				Workspace: worktree, Endpoint: server.URL, Token: "test-token", ClientID: "codex", MailName: "author", MailHost: "fabrica",
			})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				bridge.maintainWebSocketLoop(ctx)
			}()
			defer func() { cancel(); <-done }()
			posts := func() []protocol.RoomMessage {
				var messages []protocol.RoomMessage
				_ = db.Read(func(state *store.State) error {
					for _, message := range state.RoomMessages[protocol.LobbyThreadID] {
						if message.Kind == "contract" {
							messages = append(messages, message)
						}
					}
					return nil
				})
				return messages
			}
			require.Eventually(t, func() bool { return len(posts()) == 1 }, 5*time.Second, 10*time.Millisecond)
			first := posts()[0]
			assert.Equal(t, tc.channel, protocol.EffectiveRoomChannel(first.Channel))
			assert.Equal(t, "author", first.Author.Handle)
			assert.Empty(t, first.Mentions)
			require.NotNil(t, first.Wake)
			assert.False(t, *first.Wake)
			require.Len(t, first.Blocks, 1)
			event, err := protocol.ParseContractEvent(first.Blocks[0])
			require.NoError(t, err)
			assert.Equal(t, protocol.ContractEvent{Repository: "cafecito-games/uzir", Branch: "issue-7575", Issue: 7575, Event: "implementing"}, event)
			assert.NotContains(t, first.Body, "git@")
			assert.NotContains(t, first.Body, dir)

			// Simulate a fresh watcher on reconnect, then repeated polls.
			last := bridge.announceIssueBranch(ctx, protocol.ClientMailRegistration{})
			last = bridge.announceIssueBranch(ctx, last)
			require.Len(t, posts(), 1)
			_, err = service.SetStatus(orchestrator.CallerIdentity{Kind: "orchestrator-client", ClientID: "codex", SessionID: bridge.sessionID},
				orchestrator.SetStatusInput{Summary: "Keeping an explicit summary", Channels: &[]string{"backend"}})
			require.NoError(t, err)
			switchBranch := func(args ...string) {
				t.Helper()
				_, switchErr := git.Run(ctx, worktree, args...)
				require.NoError(t, switchErr)
				bridge.refreshGitRegistration(ctx)
				last = bridge.announceIssueBranch(ctx, last)
			}
			switchBranch("switch", "--detach")
			assert.Empty(t, bridge.Mailbox().Branch)
			switchBranch("switch", "-c", "issue-7575-7576")
			switchBranch("switch", "-c", "issue-7575-@all")
			switchBranch("switch", "-c", "issue-0")
			assert.Len(t, posts(), 1)
			switchBranch("switch", "-c", "issue-7576")
			require.Len(t, posts(), 2)
			assert.Contains(t, posts()[1].Body, "cafecito-games/uzir#7576")
			assert.Equal(t, "issue-7576", bridge.Mailbox().Branch)
			assert.Equal(t, "Keeping an explicit summary", bridge.Mailbox().Summary)
			assert.Contains(t, bridge.Mailbox().Channels, "backend")
		})
	}
}

func TestContractPaths(t *testing.T) {
	dir, run := contractTestRepo(t, "Uzir")
	base := run("rev-parse", "HEAD")
	fixtures := filepath.Join(dir, "fixtures")
	require.NoError(t, os.Mkdir(fixtures, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(fixtures, "input one"), []byte("private file contents"), 0o600))
	run("add", "fixtures")
	run("commit", "-m", "Change fixture")
	fixture := run("rev-parse", "HEAD")
	run("mv", "fixtures/input one", "scriptsim.go")
	run("commit", "-m", "Rename")
	head := run("rev-parse", "HEAD")
	require.NoError(t, os.MkdirAll(fixtures, 0o700))
	bridge := NewBridge(Configuration{Workspace: fixtures})

	for _, tc := range []struct {
		name, repository, from, to string
		explicit, want             []string
	}{
		{"fixture-only", "cafecito-games/Uzir", base, fixture, nil, []string{"fixtures/input one"}},
		{"rename", "cafecito-games/uzir", fixture, head, nil, []string{"fixtures/input one", "scriptsim.go"}},
		{"known empty", "cafecito-games/uzir", head, head, nil, []string{}},
		{"unknown revision", "cafecito-games/uzir", strings.Repeat("a", 40), head, nil, nil},
		{"option", "cafecito-games/uzir", "--help", head, nil, nil},
		{"unrelated repo", "other/uzir", base, head, nil, nil},
		{"preserve explicit list", "cafecito-games/uzir", base, head, []string{"one"}, []string{"one"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := map[string]any{"repository": tc.repository, "issue": 7575, "event": "ci_failing", "commit": tc.to, "baseCommit": tc.from}
			if tc.explicit != nil {
				data["paths"] = tc.explicit
			}
			raw, err := json.Marshal(orchestrator.PostRoomMessageInput{
				ThreadID: protocol.LobbyThreadID, Kind: "contract", IdempotencyKey: "one", Body: "CI repair",
				Blocks: []protocol.StructuredBlock{{Schema: "contract-event@1", Data: data}},
			})
			require.NoError(t, err)
			payload := bridge.withContractPaths(t.Context(), raw)
			assert.NotContains(t, string(payload), "private file contents")
			if tc.want == nil {
				assert.JSONEq(t, string(raw), string(payload))
			}
			var post orchestrator.PostRoomMessageInput
			require.NoError(t, json.Unmarshal(payload, &post))
			assert.Equal(t, "one", post.IdempotencyKey)
			assert.Equal(t, "CI repair", post.Body)
			require.Len(t, post.Blocks, 1)
			if tc.want != nil {
				event, err := protocol.ParseContractEvent(post.Blocks[0])
				require.NoError(t, err)
				assert.Equal(t, tc.want, event.Paths)
			}
		})
	}

	for _, remote := range []string{"https://token:password@example.com/org/repo.git", "file:///private/path/to/repo", "/tmp/repo", "git@example.com:org/ghp_01234567890123456789.git"} {
		run("remote", "set-url", "origin", remote)
		assert.Equal(t, "Uzir", contractRepository(t.Context(), dir, "Uzir"))
	}
}
