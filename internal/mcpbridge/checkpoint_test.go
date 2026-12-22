package mcpbridge

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestInboxCheckpoint_DeduplicateConcurrentCalls(t *testing.T) {
	bridge := &Bridge{}
	checkpoint := protocol.InboxCheckpoint{MailboxID: "a", MailCount: 99, MailSequence: 101, FirstLobbySequence: 505, LobbyCount: 4, LobbySequence: 540}
	bridge.storeMailbox(protocol.AgentMailbox{ID: "b"})
	assert.Empty(t, bridge.appendCheckpointHint(nil, checkpoint))
	bridge.storeMailbox(protocol.AgentMailbox{ID: "a"})

	var group sync.WaitGroup
	var total atomic.Int32
	for range 16 {
		group.Go(func() {
			if len(bridge.appendCheckpointHint(nil, checkpoint)) != 0 {
				total.Add(1)
			}
		})
	}
	group.Wait()
	assert.Equal(t, int32(1), total.Load())
	checkpoint.MailSequence++
	next := bridge.appendCheckpointHint(nil, checkpoint)
	require.Len(t, next, 1)
	assert.Contains(t, next[0].(*mcp.TextContent).Text, `"afterSequence":101`)
	assert.NotContains(t, next[0].(*mcp.TextContent).Text, "read_room")
	checkpoint.MailSequence--
	assert.Empty(t, bridge.appendCheckpointHint(nil, checkpoint))
}
