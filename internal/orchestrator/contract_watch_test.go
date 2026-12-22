package orchestrator

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestContractWatchMatch(t *testing.T) {
	watch := protocol.ContractWatch{Repository: "org/Engine", Issue: 7575, Paths: []string{"formats.json", "api/**"}, Events: []string{"contract_changed", "integration_ready", "ci_failing", "merged"}}
	for _, tc := range []struct {
		name     string
		event    string
		paths    []string
		breaking bool
		want     string
	}{
		{"exact", "contract_changed", []string{"formats.json"}, false, "watched paths changed"},
		{"nested", "contract_changed", []string{"api/server/test.go"}, true, "[breaking]"},
		{"prefix boundary", "contract_changed", []string{"api-tools/user.go"}, false, ""},
		{"unrelated", "contract_changed", []string{"docs/formats.json"}, true, ""},
		{"private fixture update", "ci_failing", []string{"tests/fixture.bin"}, false, "no watched paths changed"},
		{"empty diff", "integration_ready", []string{}, false, "no watched paths changed"},
		{"unknown diff", "ci_failing", nil, false, "path impact unknown"},
		{"urgent missing diff", "contract_changed", nil, true, "path impact unknown"},
		{"merged", "merged", nil, false, "merged"},
		{"ignored", "implementing", nil, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := contractStream{watches: []protocol.ContractWatch{watch}}
			event := protocol.ContractEvent{Repository: "org/engine", Issue: 7575, Event: tc.event, Paths: tc.paths, Breaking: tc.breaking}
			msg := protocol.RoomMessage{Sequence: 3, Channel: "engine", Author: protocol.RoomAuthor{Handle: "engine-agent"}}
			notice, matched := stream.match(event, msg)
			require.Equal(t, tc.want != "", matched)
			if matched {
				assert.Contains(t, notice.Summary, tc.want)
				assert.Contains(t, notice.Summary, "from @engine-agent")
				assert.Equal(t, tc.breaking, notice.Urgent)
				msg.Wake = new(false)
				silent, _ := stream.match(event, msg)
				assert.False(t, silent.Urgent)
			}
			event.Issue++
			_, matched = stream.match(event, msg)
			assert.False(t, matched)
			event.Issue--
			event.Repository = "elsewhere/engine"
			_, matched = stream.match(event, msg)
			assert.False(t, matched)
		})
	}
}

func TestContractWatchesExpireByIssue(t *testing.T) {
	stream := contractStream{watches: []protocol.ContractWatch{{Repository: "engine", Events: []string{"merged"}}}}
	add := `{"action":"add","repository":"engine","id":"pin","issue":4,"events":["ci_failing"],"untilMerged":true}`
	require.NoError(t, stream.edit(json.RawMessage(add)))
	require.NoError(t, stream.edit(json.RawMessage(add)))
	require.Len(t, stream.watches, 2)
	require.Error(t, stream.edit(json.RawMessage(strings.Replace(add, "ci_failing", "unknown", 1))))
	assert.Equal(t, []string{"ci_failing"}, stream.watches[1].Events)
	require.Error(t, stream.edit(json.RawMessage(`{"action":"remove"}`)))
	require.NoError(t, stream.edit(json.RawMessage(`{"action":"remove","id":"pin"}`)))
	require.Len(t, stream.watches, 1)
	require.NoError(t, stream.edit(json.RawMessage(add)))
	event := protocol.ContractEvent{Repository: "engine", Issue: 5, Event: "merged"}
	stream.match(event, protocol.RoomMessage{})
	require.Len(t, stream.watches, 2)
	event.Issue = 4
	stream.match(event, protocol.RoomMessage{})
	require.Len(t, stream.watches, 1)
	assert.Empty(t, stream.watches[0].ID)
}

func TestContractWatchScopedAndBoundedReplay(t *testing.T) {
	watch := protocol.ContractWatch{Repository: "engine", Events: []string{"implementing"}}
	stream := contractStream{watches: []protocol.ContractWatch{watch, watch}}
	scope := &protocol.AccessGrantScope{RoomChannels: []string{"public"}}
	mailbox := protocol.AgentMailbox{ID: "consumer", Kind: "mcp-session"}
	msg := protocol.RoomMessage{ThreadID: protocol.LobbyThreadID, Kind: "contract", Channel: "public", Blocks: []protocol.StructuredBlock{{
		Schema: protocol.BlockSchemaContractEvent, Version: 1, Data: map[string]any{"repository": "engine", "issue": 42, "event": "implementing"},
	}}}
	state := &store.State{RoomMessages: map[string][]protocol.RoomMessage{}, LobbyMessageAuthorMailboxes: map[string]string{"self": "consumer"}}
	var messages []protocol.RoomMessage
	for i := range contractReplayLimit + 1 {
		messages = append(messages, protocol.RoomMessage{Sequence: int64(i + 1), Kind: "finding"})
	}
	msg.Sequence = int64(len(messages) + 1)
	msg.ID = "self"
	messages = append(messages, msg)
	msg.Sequence++
	msg.ID = "restricted"
	msg.Channel = "hidden"
	messages = append(messages, msg)
	state.RoomMessages[protocol.LobbyThreadID] = messages
	var update protocol.ContractUpdate
	stream.collect(state, scope, mailbox, &update, false)
	assert.Empty(t, update.Notices, "self, out-of-scope and routine live activity")
	stream.collect(state, scope, mailbox, &update, true)
	require.Len(t, update.Notices, 1)
	assert.Contains(t, update.Notices[0].Summary, "limited")
	msg.Channel = "public"
	for i := range protocol.MaxContractNotices + 2 {
		msg.Sequence++
		msg.ID = fmt.Sprintf("seq-%d", i)
		messages = append(messages, msg)
	}
	state.RoomMessages[protocol.LobbyThreadID] = messages
	update = protocol.ContractUpdate{}
	stream.through = msg.Sequence - 1
	stream.collect(state, scope, mailbox, &update, true)
	require.Len(t, update.Notices, 1, "overlapping watches should not duplicate notices")
	assert.Contains(t, update.Notices[0].Summary, fmt.Sprintf("lobby #%d", msg.Sequence))
	stream.through = 0
	update = protocol.ContractUpdate{}
	stream.collect(state, scope, mailbox, &update, true)
	require.Len(t, update.Notices, protocol.MaxContractNotices)
	assert.Contains(t, update.Notices[len(update.Notices)-1].Summary, fmt.Sprintf("lobby #%d", msg.Sequence))
}
