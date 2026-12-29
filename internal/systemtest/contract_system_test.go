//go:build system

package systemtest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestSystemCrossRepositorySubscriptions(t *testing.T) {
	binary := ensureCompiledBinaries(t).orchestraPath
	home := t.TempDir()
	env := buildIsolatedBaseEnvironment(t, "HOME="+home, "ORCHESTRA_CONFIG=none")
	listen := allocateFreeLoopbackAddress(t)
	hub := startManagedProcess(t, "contract-relay", binary, []string{"relay", "--listen", listen, "--data-dir", t.TempDir()}, env)
	waitForMasterReady(t, "http://"+listen, hub)

	consumerDir := filepath.Join(t.TempDir(), "editor")
	initializeGitRepositoryOnBranch(t, consumerDir, "main")
	// Each layer contributes to the effective watch. The bridge must inherit
	// the producer, replace the events, and use the local path filter.
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".orchestra"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(consumerDir, ".orchestra"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".orchestra", "subscriptions.yaml"), []byte(`subscriptions:
  engine-api:
    repository: engine
    events: [merged]
    paths: [fixtures/**]
`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(consumerDir, ".orchestra", "subscriptions.yaml"), []byte(`subscriptions:
  engine-api:
    events: [implementing, contract_changed, ci_failing, merged]
`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(consumerDir, ".orchestra", "subscriptions.local.yaml"), []byte(`subscriptions:
  engine-api:
    paths: [apps/scriptsim/**]
`), 0o600))
	consumer, _ := startBareLobbyMCPSession(t, binary, consumerDir, env, "editor-agent")
	assert.Empty(t, checkpointHints(t, consumer))

	// The two agents do not know each other's addresses or share a repository channel.
	producerDir := filepath.Join(t.TempDir(), "engine")
	git := initializeGitRepositoryOnBranch(t, producerDir, "issue-7575")

	var identity struct {
		Mailbox protocol.AgentMailbox `json:"mailbox"`
	}
	consumer.callTool(t, "get_mail_identity", map[string]any{}, &identity)
	producer, _ := startBareLobbyMCPSession(t, binary, producerDir, env, "engine-agent")

	// Starting on an issue-N branch or calling set_status without an issue claim must not publish implementing.
	assert.Empty(t, checkpointHints(t, producer))
	producer.callTool(t, "set_status", map[string]any{"summary": "Reviewing engine #7575"}, nil)
	assert.Empty(t, checkpointHints(t, consumer))

	var claimResult orchestrator.SetStatusResult
	claimResponse := producer.callRPC(t, "tools/call", map[string]any{
		"name":      "set_status",
		"arguments": map[string]any{"summary": "Implementing engine #7575", "issue": 7575},
	})
	require.Nil(t, claimResponse["error"])
	rawClaimResult, _ := claimResponse["result"].(map[string]any)
	claimContent, _ := rawClaimResult["content"].([]any)
	require.Len(t, claimContent, 2)
	firstText, _ := claimContent[0].(map[string]any)["text"].(string)
	require.NoError(t, json.Unmarshal([]byte(firstText), &claimResult))
	assert.Equal(t, []string{identity.Mailbox.Address}, claimResult.InterestedConsumers)
	secondText, _ := claimContent[1].(map[string]any)["text"].(string)
	assert.Contains(t, secondText, identity.Mailbox.Address)

	// Repeating the same issue claim with an updated summary must not create a duplicate lobby post.
	producer.callTool(t, "set_status", map[string]any{"summary": "Implementing engine #7575: API update", "issue": 7575}, nil)
	require.Eventually(t, func() bool {
		return strings.Contains(checkpointHints(t, consumer), "engine#7575 implementing")
	}, 10*time.Second, 100*time.Millisecond, "explicit work claim notification")

	commit := func(path string) string {
		t.Helper()
		full := filepath.Join(producerDir, path)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o700))
		require.NoError(t, os.WriteFile(full, []byte("test data"), 0o600))
		git("add", path)
		git("commit", "-m", "Add "+path)
		return git("rev-parse", "HEAD")
	}
	publish := func(event, base, sha string) {
		t.Helper()
		producer.callTool(t, "post_room_message", map[string]any{
			"threadId": "lobby", "channel": "engine", "kind": "contract",
			"idempotencyKey": event, "body": "Engine work update",
			"blocks": []protocol.StructuredBlock{{
				Schema: "contract-event", Version: 1,
				Data: map[string]any{
					"repository": "engine", "issue": 7575, "event": event,
					"commit": sha, "baseCommit": base,
				},
			}},
		}, nil)
	}
	initial := git("rev-parse", "HEAD")
	api := commit("apps/scriptsim/api.go")
	publish("contract_changed", initial, api)
	assert.Contains(t, checkpointHints(t, consumer), "engine#7575 contract_changed")
	sha := commit("fixtures/input.json")
	publish("ci_failing", api, sha)
	assert.Contains(t, checkpointHints(t, consumer), "no watched paths changed")
	publish("merged", initial, sha)
	hints := checkpointHints(t, consumer)
	assert.Contains(t, hints, "engine#7575 merged")
	assert.Contains(t, hints, sha)
	assert.Empty(t, checkpointHints(t, consumer))

	var room orchestrator.ReadRoomResult
	consumer.callTool(t, "read_room", map[string]any{"threadId": "lobby", "channel": "engine"}, &room)
	assert.Zero(t, room.LastReadSequence, "targeted notifications must not acknowledge the lobby")
	require.Len(t, room.Messages, 4)
}
