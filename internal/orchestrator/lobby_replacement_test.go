package orchestrator

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestLobbyReplacementFindsHandoffAfterRestart(t *testing.T) {
	service, db, dir := openTestLobbyCursorService(t, ServiceModeRelay)
	for _, key := range []string{"old", "handoff", "unrelated"} {
		topic := "pack format"
		if key == "unrelated" {
			topic = "build tooling"
		}
		post, err := service.PostRoomMessage(CallerIdentity{Kind: "operator"}, PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, IdempotencyKey: key, Kind: "decision", Topic: topic, Body: key,
		})
		require.NoError(t, err)
		if key == "handoff" {
			require.NoError(t, service.setLobbyPin(post.Message.Sequence, true))
		}
	}
	service.Close()
	require.NoError(t, db.Close())

	reopened, err := store.Open(dir)
	require.NoError(t, err)
	defer reopened.Close()
	const token = "replacement-test-token"
	relay, err := NewService(ServiceOptions{Mode: ServiceModeRelay, Store: reopened, Token: token})
	require.NoError(t, err)
	defer relay.Close()
	server := httptest.NewServer(relay.Handler())
	defer server.Close()
	endpoint := server.URL + "/mcp"
	session := initializeMCPHTTPSession(t, endpoint, token)
	read := func(id int, args map[string]any) ReadRoomResult {
		t.Helper()
		args["threadId"] = protocol.LobbyThreadID
		_, response, raw := callMCPHTTPTool(t, endpoint, session, token, id, "read_room", args)
		require.Nil(t, response.Error, string(raw))
		require.False(t, response.Result.IsError, string(raw))
		var result ReadRoomResult
		require.NoError(t, json.Unmarshal(response.Result.StructuredContent, &result))
		return result
	}

	preview := read(2, map[string]any{"latest": true, "search": "PACK", "kinds": []string{"decision"}, "limit": 1})
	require.Len(t, preview.Messages, 1)
	assert.Equal(t, "handoff", preview.Messages[0].Body)
	assert.True(t, preview.Messages[0].Pinned)
	assert.True(t, preview.HasMore)
	assert.Zero(t, preview.LastReadSequence)
	firstUnread := read(3, map[string]any{"limit": 1})
	require.Len(t, firstUnread.Messages, 1)
	assert.Equal(t, "old", firstUnread.Messages[0].Body)
	// A newer decision in another conversation must not displace the handoff.
	conversation := read(4, map[string]any{"latest": true, "conversationId": preview.Messages[0].ConversationID, "limit": 1})
	require.Len(t, conversation.Messages, 1)
	assert.Equal(t, preview.Messages[0].ID, conversation.Messages[0].ID)
	assert.False(t, conversation.HasMore)
	assert.Empty(t, conversation.Path)
	assert.Equal(t, firstUnread.LastReadSequence, conversation.LastReadSequence)
}
