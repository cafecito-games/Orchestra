package orchestrator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func openTestLobbyCursorService(t *testing.T, mode ServiceMode) (*Service, *store.Store, string) {
	t.Helper()
	dataDirectory := filepath.Join(t.TempDir(), "hub")
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = openedStore.Close()
	})

	fixedNow := time.Date(2026, 12, 21, 16, 0, 0, 0, time.UTC)
	service, err := NewService(ServiceOptions{
		Mode:  mode,
		Store: openedStore,
		Token: "lobby-cursor-secret",
		Now:   func() time.Time { return fixedNow },
	})
	require.NoError(t, err)
	t.Cleanup(service.Close)
	return service, openedStore, dataDirectory
}

func TestReadRoomInputUnmarshalJSONAfterSequencePresence(t *testing.T) {
	testCases := []struct {
		name              string
		rawJSON           string
		expectedSequence  int64
		expectedSpecified bool
	}{
		{
			name:              "omitted afterSequence",
			rawJSON:           `{"threadId":"lobby"}`,
			expectedSequence:  0,
			expectedSpecified: false,
		},
		{
			name:              "null afterSequence",
			rawJSON:           `{"threadId":"lobby","afterSequence":null}`,
			expectedSequence:  0,
			expectedSpecified: false,
		},
		{
			name:              "explicit zero afterSequence",
			rawJSON:           `{"threadId":"lobby","afterSequence":0}`,
			expectedSequence:  0,
			expectedSpecified: true,
		},
		{
			name:              "explicit positive afterSequence",
			rawJSON:           `{"threadId":"lobby","afterSequence":7}`,
			expectedSequence:  7,
			expectedSpecified: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var decoded ReadRoomInput
			require.NoError(t, json.Unmarshal([]byte(testCase.rawJSON), &decoded))
			assert.Equal(t, "lobby", decoded.ThreadID)
			assert.Equal(t, testCase.expectedSequence, decoded.AfterSequence)
			assert.Equal(t, testCase.expectedSpecified, decoded.AfterSequenceSpecified)
		})
	}
}

func TestLobbyCursor_IndependentSessionsAndChannelFiltering(t *testing.T) {
	service, openedStore, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)

	alphaMailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Harness:       "claude-code",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"main", "orchestra"}, alphaMailbox.Channels)

	betaMailbox, err := service.RegisterClientMailbox("client-beta", "sess-beta", &protocol.ClientMailRegistration{
		RequestedName: "beta",
		Host:          "fabrica",
		Harness:       "codex",
		Repository:    "Frontend",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"main", "frontend"}, betaMailbox.Channels)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}
	betaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-beta", SessionID: "sess-beta"}

	msg1, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "msg-1",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Main announcement #1",
	})
	require.NoError(t, err)
	msg2, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "msg-2",
		Channel:        "orchestra",
		Kind:           "finding",
		Body:           "Orchestra update #2",
	})
	require.NoError(t, err)
	msg3, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "msg-3",
		Channel:        "frontend",
		Kind:           "finding",
		Body:           "Frontend update #3",
	})
	require.NoError(t, err)

	// Alpha argument-less read omits hub presence join entries, returns main and orchestra, skips frontend, and advances cursor to msg3.
	alphaFirst, err := service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, alphaFirst.Messages, 2)
	assert.Equal(t, msg1.Message.Sequence, alphaFirst.Messages[0].Sequence)
	assert.Equal(t, msg2.Message.Sequence, alphaFirst.Messages[1].Sequence)
	assert.Equal(t, msg3.Message.Sequence, alphaFirst.ThroughSequence)
	assert.Equal(t, msg3.Message.Sequence, alphaFirst.LastReadSequence)

	// Alpha second argument-less read returns nothing new.
	alphaSecond, err := service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	assert.Empty(t, alphaSecond.Messages)
	assert.Equal(t, msg3.Message.Sequence, alphaSecond.LastReadSequence)
	assert.Equal(t, msg3.Message.Sequence, alphaSecond.ThroughSequence)

	// Beta cursor is completely independent (still 0 before reading), and presence join entries are excluded from unread count.
	betaIdentityBefore, err := service.GetMailIdentity(betaCaller)
	require.NoError(t, err)
	assert.Equal(t, int64(0), betaIdentityBefore.LobbyReadSequence)
	require.NotNil(t, betaIdentityBefore.LobbyUnreadCount)
	assert.Equal(t, 2, *betaIdentityBefore.LobbyUnreadCount)

	// Beta channel:"*" read returns all 3 non-presence entries across every channel without advancing beta's cursor.
	betaWildcard, err := service.ReadRoom(betaCaller, ReadRoomInput{
		ThreadID: protocol.LobbyThreadID,
		Channel:  protocol.AllRoomChannels,
	})
	require.NoError(t, err)
	require.Len(t, betaWildcard.Messages, 3)
	assert.Equal(t, int64(0), betaWildcard.LastReadSequence)

	// Beta default read gets main and frontend and advances beta's cursor to msg3.
	betaDefault, err := service.ReadRoom(betaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, betaDefault.Messages, 2)
	assert.Equal(t, msg1.Message.Sequence, betaDefault.Messages[0].Sequence)
	assert.Equal(t, msg3.Message.Sequence, betaDefault.Messages[1].Sequence)
	assert.Equal(t, msg3.Message.Sequence, betaDefault.LastReadSequence)

	// Post msg4 on orchestra: alpha sees msg4; beta's cursor remains at msg3 until beta reads again.
	msg4, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "msg-4",
		Channel:        "orchestra",
		Kind:           "finding",
		Body:           "Orchestra update #4",
	})
	require.NoError(t, err)

	alphaThird, err := service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, alphaThird.Messages, 1)
	assert.Equal(t, msg4.Message.Sequence, alphaThird.Messages[0].Sequence)
	assert.Equal(t, msg4.Message.Sequence, alphaThird.LastReadSequence)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, msg4.Message.Sequence, state.Mailboxes[alphaMailbox.ID].LobbyReadSequence)
		assert.Equal(t, msg3.Message.Sequence, state.Mailboxes[betaMailbox.ID].LobbyReadSequence)
		assert.Nil(t, state.Mailboxes[alphaMailbox.ID].LobbyUnreadCount)
		assert.Nil(t, state.Mailboxes[alphaMailbox.ID].LobbyUnreadMentionCount)
		return nil
	}))
}

func TestLobbyCursor_UnreadCountsMentionsAliasesAndListMailboxes(t *testing.T) {
	service, openedStore, _ := openTestLobbyCursorService(t, ServiceModeRelay)

	// Register alice on fabrica (orchestra), rename to reviewer-1 so "alice" becomes an alias.
	aliceInitial, err := service.RegisterClientMailbox("client-alice", "sess-alice", &protocol.ClientMailRegistration{
		RequestedName: "alice",
		Host:          "fabrica",
		Harness:       "claude-code",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)

	aliceCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alice", SessionID: "sess-alice"}
	aliceRenamed, err := service.SetMailIdentity(aliceCaller, SetMailIdentityInput{Name: "reviewer-1"})
	require.NoError(t, err)
	require.Equal(t, "reviewer-1", aliceRenamed.Handle)
	require.Contains(t, aliceRenamed.Aliases, "alice@fabrica")

	// Register bob on fabrica and a peer also named reviewer-1 on another host to verify own-post exclusion does not collide by handle.
	bobMailbox, err := service.RegisterClientMailbox("client-bob", "sess-bob", &protocol.ClientMailRegistration{
		RequestedName: "bob",
		Host:          "fabrica",
		Harness:       "codex",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	peerSameHandle, err := service.RegisterClientMailbox("client-remote", "sess-remote", &protocol.ClientMailRegistration{
		RequestedName: "reviewer-1",
		Host:          "bunker",
		Harness:       "gemini",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	require.Equal(t, "reviewer-1", peerSameHandle.Handle)

	bobCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-bob", SessionID: "sess-bob"}
	remoteCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-remote", SessionID: "sess-remote"}
	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}

	// #1: bob posts in main without mention -> unread (+1), mention (+0).
	_, err = service.PostRoomMessage(bobCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-1",
		Channel:        "main",
		Kind:           "finding",
		Body:           "General status update",
	})
	require.NoError(t, err)

	// #2: bob posts in orchestra mentioning old alias @alice -> unread (+1), mention (+1).
	_, err = service.PostRoomMessage(bobCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-2",
		Channel:        "orchestra",
		Kind:           "question",
		Body:           "Hey @alice can you review this?",
	})
	require.NoError(t, err)

	// #3: bob posts in main mentioning prefix @reviewer (matches reviewer-1 via MatchesHandleMention) -> unread (+1), mention (+1).
	_, err = service.PostRoomMessage(bobCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-3",
		Channel:        "main",
		Kind:           "question",
		Body:           "@reviewer please take a look",
	})
	require.NoError(t, err)

	// #4: alice posts herself mentioning @reviewer-1 -> excluded as own post (+0, +0).
	_, err = service.PostRoomMessage(aliceCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-4",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Self note mentioning @reviewer-1",
	})
	require.NoError(t, err)

	// #5: bob posts in unsubscribed channel "other" mentioning @reviewer-1 -> excluded (+0, +0).
	_, err = service.PostRoomMessage(bobCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-5",
		Channel:        "other",
		Kind:           "question",
		Body:           "@reviewer-1 in unsubscribed channel",
	})
	require.NoError(t, err)

	// #6: peer on bunker with same handle "reviewer-1" posts in main -> NOT alice's own post (+1, +0).
	_, err = service.PostRoomMessage(remoteCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "u-6",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Hello from bunker peer",
	})
	require.NoError(t, err)

	// Inject a hub presence entry mentioning @reviewer-1 -> excluded (+0, +0).
	var finalLobbyHead int64
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		head := state.RoomHeads[protocol.LobbyThreadID]
		head.HeadSequence++
		finalLobbyHead = head.HeadSequence
		state.RoomHeads[protocol.LobbyThreadID] = head
		state.RoomMessages[protocol.LobbyThreadID] = append(state.RoomMessages[protocol.LobbyThreadID], protocol.RoomMessage{
			Sequence:  head.HeadSequence,
			ID:        protocol.NewRoomMessageIdentifier(),
			ThreadID:  protocol.LobbyThreadID,
			CreatedAt: service.nowUTC(),
			Author:    protocol.RoomAuthor{Kind: protocol.RoomAuthorKindSystem},
			Kind:      protocol.RoomMessageKindPresence,
			Channel:   "main",
			Body:      "joined @reviewer-1",
			Mentions:  []string{"@reviewer-1"},
		})
		return nil
	})
	require.NoError(t, err)

	// Verify get_mail_identity for alice before reading.
	aliceIdentity, err := service.GetMailIdentity(aliceCaller)
	require.NoError(t, err)
	assert.Equal(t, aliceInitial.ID, aliceIdentity.ID)
	assert.Equal(t, int64(0), aliceIdentity.LobbyReadSequence)
	require.NotNil(t, aliceIdentity.LobbyUnreadCount)
	require.NotNil(t, aliceIdentity.LobbyUnreadMentionCount)
	assert.Equal(t, 4, *aliceIdentity.LobbyUnreadCount)
	assert.Equal(t, 2, *aliceIdentity.LobbyUnreadMentionCount)

	// Verify list_mailboxes via MCP tool includes counts ONLY on alice's own mailbox and omits them on peers in JSON.
	rawListed, err := service.ExecuteOrchestratorTool(t.Context(), aliceCaller, "list_mailboxes", json.RawMessage(`{}`))
	require.NoError(t, err)

	var rawListPayload struct {
		Mailboxes []map[string]json.RawMessage `json:"mailboxes"`
	}
	require.NoError(t, json.Unmarshal(rawListed, &rawListPayload))
	require.Len(t, rawListPayload.Mailboxes, 3)

	seenAlice := false
	seenBob := false
	for _, entry := range rawListPayload.Mailboxes {
		var mailboxID string
		require.NoError(t, json.Unmarshal(entry["id"], &mailboxID))
		switch mailboxID {
		case aliceInitial.ID:
			seenAlice = true
			assert.Equal(t, "4", string(entry["lobbyUnreadCount"]))
			assert.Equal(t, "2", string(entry["lobbyUnreadMentionCount"]))
		case bobMailbox.ID:
			seenBob = true
			assert.NotContains(t, entry, "lobbyUnreadCount")
			assert.NotContains(t, entry, "lobbyUnreadMentionCount")
		default:
			assert.NotContains(t, entry, "lobbyUnreadCount")
			assert.NotContains(t, entry, "lobbyUnreadMentionCount")
		}
	}
	assert.True(t, seenAlice)
	assert.True(t, seenBob)

	// Verify counts are never stored in store.State.Mailboxes.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		for _, stored := range state.Mailboxes {
			assert.Nil(t, stored.LobbyUnreadCount)
			assert.Nil(t, stored.LobbyUnreadMentionCount)
		}
		return nil
	}))

	// Verify operator get_mail_identity and ListMailboxes omit lobby unread counts.
	operatorIdentity, err := service.GetMailIdentity(operatorCaller)
	require.NoError(t, err)
	assert.Nil(t, operatorIdentity.LobbyUnreadCount)
	assert.Nil(t, operatorIdentity.LobbyUnreadMentionCount)

	operatorList, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	for _, item := range operatorList.Mailboxes {
		assert.Nil(t, item.LobbyUnreadCount)
		assert.Nil(t, item.LobbyUnreadMentionCount)
	}

	// Alice reads the lobby (default read) -> presence entries are omitted, cursor advances to finalLobbyHead,
	// and unread/unread-mention counts drop to explicit 0 in JSON.
	readResult, err := service.ReadRoom(aliceCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	assert.Equal(t, finalLobbyHead, readResult.LastReadSequence)
	for _, entry := range readResult.Messages {
		assert.NotEqual(t, protocol.RoomMessageKindPresence, entry.Kind)
	}

	rawIdentityAfter, err := service.ExecuteOrchestratorTool(t.Context(), aliceCaller, "get_mail_identity", json.RawMessage(`{}`))
	require.NoError(t, err)
	var identityPayload struct {
		Mailbox map[string]json.RawMessage `json:"mailbox"`
	}
	require.NoError(t, json.Unmarshal(rawIdentityAfter, &identityPayload))
	var decodedReadSequence int64
	require.NoError(t, json.Unmarshal(identityPayload.Mailbox["lobbyReadSequence"], &decodedReadSequence))
	assert.Equal(t, finalLobbyHead, decodedReadSequence)
	assert.Contains(t, identityPayload.Mailbox, "lobbyUnreadCount")
	assert.Equal(t, "0", string(identityPayload.Mailbox["lobbyUnreadCount"]))
	assert.Contains(t, identityPayload.Mailbox, "lobbyUnreadMentionCount")
	assert.Equal(t, "0", string(identityPayload.Mailbox["lobbyUnreadMentionCount"]))
}

func TestLobbyCursor_FilteredReadsAndMonotonicity(t *testing.T) {
	service, openedStore, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)

	alphaMailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}

	msg1, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "f-1",
		Channel:        "main",
		Kind:           "finding",
		Labels:         map[string]string{"area": "db"},
		Body:           "Main finding #1",
	})
	require.NoError(t, err)
	msg2, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "f-2",
		Channel:        "orchestra",
		Kind:           "question",
		Labels:         map[string]string{"area": "api"},
		Body:           "Orchestra question #2",
	})
	require.NoError(t, err)
	msg3, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "f-3",
		Channel:        "other",
		Kind:           "finding",
		Body:           "Other channel #3",
	})
	require.NoError(t, err)
	msg4, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "f-4",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Main finding #4",
	})
	require.NoError(t, err)

	filteredCases := []struct {
		name  string
		input ReadRoomInput
	}{
		{name: "explicit main channel", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Channel: "main"}},
		{name: "explicit subscribed channel", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Channel: "orchestra"}},
		{name: "wildcard channel", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Channel: "*"}},
		{name: "kinds filter", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Kinds: []string{"question"}}},
		{name: "explicit presence kinds filter", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Kinds: []string{protocol.RoomMessageKindPresence}}},
		{name: "labels filter", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, Labels: []string{"area=db"}}},
		{name: "out-of-order higher afterSequence", input: ReadRoomInput{ThreadID: protocol.LobbyThreadID, AfterSequence: msg2.Message.Sequence}},
	}

	for _, testCase := range filteredCases {
		t.Run(testCase.name, func(t *testing.T) {
			readResult, readErr := service.ReadRoom(alphaCaller, testCase.input)
			require.NoError(t, readErr)
			assert.Equal(t, int64(0), readResult.LastReadSequence)
			require.NoError(t, openedStore.Read(func(state *store.State) error {
				assert.Equal(t, int64(0), state.Mailboxes[alphaMailbox.ID].LobbyReadSequence)
				return nil
			}))
		})
	}

	// Paginated default read with limit: 2 returns msg1 and msg2, skips presence and unsubscribed msg3 before stopping at msg4,
	// so throughSequence and cursor advance to msg3; the next default read finishes through msg4.
	pageOne, err := service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID, Limit: 2})
	require.NoError(t, err)
	require.Len(t, pageOne.Messages, 2)
	assert.Equal(t, msg1.Message.Sequence, pageOne.Messages[0].Sequence)
	assert.Equal(t, msg2.Message.Sequence, pageOne.Messages[1].Sequence)
	assert.True(t, pageOne.HasMore)
	assert.Equal(t, msg3.Message.Sequence, pageOne.ThroughSequence)
	assert.Equal(t, msg3.Message.Sequence, pageOne.LastReadSequence)

	pageTwo, err := service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, pageTwo.Messages, 1)
	assert.Equal(t, msg4.Message.Sequence, pageTwo.Messages[0].Sequence)
	assert.False(t, pageTwo.HasMore)
	assert.Equal(t, msg4.Message.Sequence, pageTwo.ThroughSequence)
	assert.Equal(t, msg4.Message.Sequence, pageTwo.LastReadSequence)

	// Replaying with lower afterSequence (and small limit) never lowers cursor.
	replayLower, err := service.ReadRoom(alphaCaller, ReadRoomInput{
		ThreadID:      protocol.LobbyThreadID,
		AfterSequence: msg1.Message.Sequence,
		Limit:         1,
	})
	require.NoError(t, err)
	require.Len(t, replayLower.Messages, 1)
	assert.Equal(t, msg2.Message.Sequence, replayLower.Messages[0].Sequence)
	assert.Equal(t, msg3.Message.Sequence, replayLower.ThroughSequence)
	assert.Equal(t, msg4.Message.Sequence, replayLower.LastReadSequence)

	// Explicit JSON afterSequence: 0 replays from start (skipping presence) while keeping cursor at msg4.
	rawReplayZero, err := service.ExecuteOrchestratorTool(
		t.Context(),
		alphaCaller,
		"read_room",
		json.RawMessage(`{"threadId":"lobby","afterSequence":0,"limit":1}`),
	)
	require.NoError(t, err)
	var replayZero ReadRoomResult
	require.NoError(t, json.Unmarshal(rawReplayZero, &replayZero))
	require.Len(t, replayZero.Messages, 1)
	assert.Equal(t, msg1.Message.Sequence, replayZero.Messages[0].Sequence)
	assert.Equal(t, msg4.Message.Sequence, replayZero.LastReadSequence)

	// Failed reads leave cursor and mailboxes unchanged.
	failedCases := []struct {
		name         string
		caller       CallerIdentity
		input        ReadRoomInput
		expectedCode string
	}{
		{
			name:         "negative afterSequence",
			caller:       alphaCaller,
			input:        ReadRoomInput{ThreadID: protocol.LobbyThreadID, AfterSequence: -1},
			expectedCode: "invalid_request",
		},
		{
			name:         "invalid channel",
			caller:       alphaCaller,
			input:        ReadRoomInput{ThreadID: protocol.LobbyThreadID, Channel: "bad.channel"},
			expectedCode: "invalid_request",
		},
		{
			name:         "unknown kind",
			caller:       alphaCaller,
			input:        ReadRoomInput{ThreadID: protocol.LobbyThreadID, Kinds: []string{"nonexistent"}},
			expectedCode: "invalid_request",
		},
		{
			name:         "invalid label filter",
			caller:       alphaCaller,
			input:        ReadRoomInput{ThreadID: protocol.LobbyThreadID, Labels: []string{"=invalid"}},
			expectedCode: "invalid_request",
		},
	}

	for _, testCase := range failedCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, callErr := service.ReadRoom(testCase.caller, testCase.input)
			assertOperationErrorCode(t, callErr, testCase.expectedCode)
			require.NoError(t, openedStore.Read(func(state *store.State) error {
				assert.Equal(t, msg4.Message.Sequence, state.Mailboxes[alphaMailbox.ID].LobbyReadSequence)
				return nil
			}))
		})
	}
}

func TestLobbyCursor_OperatorReadLeavesStateIdentical(t *testing.T) {
	service, openedStore, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)

	alphaMailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "op-1",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Operator lobby message",
	})
	require.NoError(t, err)

	var mailboxesBefore map[string]protocol.AgentMailbox
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		mailboxesBefore = state.Clone().Mailboxes
		return nil
	}))

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	httpRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/threads/lobby/room", nil)
	require.NoError(t, err)
	httpRequest.Header.Set("Authorization", "Bearer lobby-cursor-secret")
	httpResponse, err := http.DefaultClient.Do(httpRequest)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, httpResponse.StatusCode)
	var httpRoom ReadRoomResult
	require.NoError(t, json.NewDecoder(httpResponse.Body).Decode(&httpRoom))
	require.NoError(t, httpResponse.Body.Close())
	require.Len(t, httpRoom.Messages, 2)
	assert.Equal(t, protocol.RoomMessageKindPresence, httpRoom.Messages[0].Kind)
	assert.Equal(t, "finding", httpRoom.Messages[1].Kind)
	assert.Equal(t, int64(0), httpRoom.LastReadSequence)

	cliRoom, err := service.ReadRoom(operatorCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, cliRoom.Messages, 2)
	assert.Equal(t, int64(0), cliRoom.LastReadSequence)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, mailboxesBefore, state.Mailboxes)
		assert.Equal(t, int64(0), state.Mailboxes[alphaMailbox.ID].LobbyReadSequence)
		return nil
	}))
}

func TestLobbyCursor_DisconnectReconnectAndHubRestartPersistence(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "hub")
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)

	fixedNow := time.Date(2026, 12, 21, 16, 30, 0, 0, time.UTC)
	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: openedStore,
		Token: "restart-secret",
		Now:   func() time.Time { return fixedNow },
	})
	require.NoError(t, err)

	registered, err := service.RegisterClientMailbox("client-alpha", "sess-1", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Harness:       "claude-code",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	var secondPostedSequence int64
	for index := 1; index <= 2; index++ {
		posted, postErr := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "persist-" + string(rune('0'+index)),
			Channel:        "main",
			Kind:           "finding",
			Body:           "Persisted lobby entry",
		})
		require.NoError(t, postErr)
		secondPostedSequence = posted.Message.Sequence
	}

	alphaSessionOne := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-1"}
	firstRead, err := service.ReadRoom(alphaSessionOne, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, firstRead.Messages, 2)
	assert.Equal(t, secondPostedSequence, firstRead.LastReadSequence)

	// Disconnect and post third entry while offline.
	service.DisconnectClientMailbox("sess-1")
	thirdPosted, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "persist-3",
		Channel:        "main",
		Kind:           "question",
		Body:           "@alpha missed this while offline",
	})
	require.NoError(t, err)

	// Reconnect with a new session ID reclaiming the same mailbox -> cursor stays at secondPostedSequence.
	reconnected, err := service.RegisterClientMailbox("client-alpha", "sess-2", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Harness:       "claude-code",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	assert.Equal(t, registered.ID, reconnected.ID)
	assert.Equal(t, secondPostedSequence, reconnected.LobbyReadSequence)

	alphaSessionTwo := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-2"}
	identityAfterReconnect, err := service.GetMailIdentity(alphaSessionTwo)
	require.NoError(t, err)
	assert.Equal(t, secondPostedSequence, identityAfterReconnect.LobbyReadSequence)
	require.NotNil(t, identityAfterReconnect.LobbyUnreadCount)
	require.NotNil(t, identityAfterReconnect.LobbyUnreadMentionCount)
	assert.Equal(t, 1, *identityAfterReconnect.LobbyUnreadCount)
	assert.Equal(t, 1, *identityAfterReconnect.LobbyUnreadMentionCount)

	// Shut down hub, close store, and reopen from disk -> cursor persists across hub restart.
	service.Close()
	require.NoError(t, openedStore.Close())

	reopenedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	defer func() { _ = reopenedStore.Close() }()

	restartedService, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: reopenedStore,
		Token: "restart-secret",
		Now:   func() time.Time { return fixedNow.Add(time.Minute) },
	})
	require.NoError(t, err)
	defer restartedService.Close()

	reconnectedAfterRestart, err := restartedService.RegisterClientMailbox("client-alpha", "sess-3", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Harness:       "claude-code",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	assert.Equal(t, registered.ID, reconnectedAfterRestart.ID)
	assert.Equal(t, secondPostedSequence, reconnectedAfterRestart.LobbyReadSequence)

	alphaSessionThree := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-3"}
	afterRestartRead, err := restartedService.ReadRoom(alphaSessionThree, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, afterRestartRead.Messages, 1)
	assert.Equal(t, thirdPosted.Message.Sequence, afterRestartRead.Messages[0].Sequence)
	assert.Equal(t, thirdPosted.Message.Sequence, afterRestartRead.LastReadSequence)
}

func TestLobbyCursor_DoesNotTouchTaskInstanceOrAttachmentCursors(t *testing.T) {
	service, openedStore, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)

	nowText := service.nowUTC()
	workThreadID := protocol.NewIdentifier("thread")
	residentInstanceID := "inst-resident-1"
	residentTaskID := "task-resident-1"
	residentRunID := "run-resident-1"
	plainInstanceID := "inst-auto-1"
	plainTaskID := "task-auto-1"
	plainRunID := "run-auto-1"

	_, err := openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID:       "node-1",
			Name:     "fabrica",
			Status:   "online",
			LastSeen: nowText,
		}
		state.Threads[workThreadID] = protocol.Thread{
			ID:        workThreadID,
			Title:     "Work thread",
			Status:    "open",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
		state.RoomHeads[workThreadID] = protocol.ThreadRoomHead{
			ThreadID:      workThreadID,
			DirectoryName: protocol.RoomDirectoryName(workThreadID, nowText),
			HeadSequence:  1,
			CreatedAt:     nowText,
			UpdatedAt:     nowText,
		}
		state.RoomMessages[workThreadID] = []protocol.RoomMessage{
			{
				Sequence:  1,
				ID:        protocol.NewRoomMessageIdentifier(),
				ThreadID:  workThreadID,
				CreatedAt: nowText,
				Author:    protocol.RoomAuthor{Kind: "operator", OperatorID: "cli"},
				Kind:      "finding",
				Channel:   "main",
				Body:      "Thread message #1",
			},
		}
		state.Attachments["att-coord"] = protocol.ThreadAttachment{
			ID:                   "att-coord",
			ThreadID:             workThreadID,
			ClientID:             "client-coord",
			SessionID:            "sess-coord",
			Status:               "attached",
			LastReadRoomSequence: 0,
			LastHeartbeatAt:      nowText,
			CreatedAt:            nowText,
			UpdatedAt:            nowText,
		}
		state.Instances[residentInstanceID] = protocol.AgentInstance{
			ID:                   residentInstanceID,
			ThreadID:             workThreadID,
			Handle:               "builder",
			Status:               "busy",
			AutoManaged:          false,
			RoomChannels:         []string{"orchestra"},
			LastReadRoomSequence: 0,
			CreatedAt:            nowText,
			UpdatedAt:            nowText,
		}
		state.Allocations["alloc-resident-1"] = protocol.InstanceAllocation{
			ID:         "alloc-resident-1",
			InstanceID: residentInstanceID,
			NodeID:     "node-1",
			HarnessID:  "codex",
			Status:     "active",
			CreatedAt:  nowText,
			UpdatedAt:  nowText,
		}
		state.Tasks[residentTaskID] = protocol.Task{
			ID:                   residentTaskID,
			ThreadID:             workThreadID,
			Title:                "Resident work",
			Status:               "running",
			LastReadRoomSequence: 0,
			CreatedAt:            nowText,
			UpdatedAt:            nowText,
		}
		state.Runs[residentRunID] = protocol.Run{
			ID:         residentRunID,
			TaskID:     &residentTaskID,
			ThreadID:   workThreadID,
			InstanceID: residentInstanceID,
			NodeID:     "node-1",
			Status:     "running",
			CreatedAt:  nowText,
		}

		state.Instances[plainInstanceID] = protocol.AgentInstance{
			ID:          plainInstanceID,
			ThreadID:    workThreadID,
			Status:      "busy",
			AutoManaged: true,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		state.Tasks[plainTaskID] = protocol.Task{
			ID:        plainTaskID,
			ThreadID:  workThreadID,
			Title:     "Dispatched task",
			Status:    "running",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
		state.Runs[plainRunID] = protocol.Run{
			ID:         plainRunID,
			TaskID:     &plainTaskID,
			ThreadID:   workThreadID,
			InstanceID: plainInstanceID,
			NodeID:     "node-1",
			Status:     "running",
			CreatedAt:  nowText,
		}
		return nil
	})
	require.NoError(t, err)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "iso-1",
		Channel:        "main",
		Kind:           "finding",
		Body:           "Lobby msg #1 for @builder",
	})
	require.NoError(t, err)
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "iso-2",
		Channel:        "orchestra",
		Kind:           "finding",
		Body:           "Lobby msg #2 on orchestra",
	})
	require.NoError(t, err)

	// Resident caller without CallerIdentity.InstanceID populated still resolves via RunID.
	residentCaller := CallerIdentity{
		Kind:     "run",
		RunID:    residentRunID,
		TaskID:   residentTaskID,
		ThreadID: workThreadID,
	}
	residentIdentityBefore, err := service.GetMailIdentity(residentCaller)
	require.NoError(t, err)
	require.NotNil(t, residentIdentityBefore.LobbyUnreadCount)
	require.NotNil(t, residentIdentityBefore.LobbyUnreadMentionCount)
	assert.Equal(t, 2, *residentIdentityBefore.LobbyUnreadCount)
	assert.Equal(t, 1, *residentIdentityBefore.LobbyUnreadMentionCount)

	preview, err := service.ReadRoom(residentCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID, Latest: true, Limit: 1})
	require.NoError(t, err)
	require.Len(t, preview.Messages, 1)
	assert.Equal(t, int64(2), preview.Messages[0].Sequence)
	assert.Zero(t, preview.LastReadSequence)
	assert.True(t, preview.HasMore)

	// Resident reads lobby -> advances mailbox cursor only, leaves task, instance, and run delivered sequences untouched.
	residentLobbyRead, err := service.ReadRoom(residentCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, residentLobbyRead.Messages, 2)
	assert.Equal(t, int64(2), residentLobbyRead.LastReadSequence)

	// Coordinator attached to workThreadID reads lobby -> advances its mailbox cursor only, leaves attachment cursor untouched.
	coordCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-coord", SessionID: "sess-coord"}
	coordLobbyRead, err := service.ReadRoom(coordCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	require.Len(t, coordLobbyRead.Messages, 1) // subscribed only to main
	assert.Equal(t, int64(2), coordLobbyRead.LastReadSequence)

	// Plain non-resident run cannot read lobby, and its list_mailboxes omits lobby counts.
	plainCaller := CallerIdentity{
		Kind:     "run",
		RunID:    plainRunID,
		TaskID:   plainTaskID,
		ThreadID: workThreadID,
	}
	_, forbiddenErr := service.ReadRoom(plainCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	assertOperationErrorCode(t, forbiddenErr, "forbidden")

	_, forbiddenErr = service.ReadRoom(plainCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID, Latest: true})
	assertOperationErrorCode(t, forbiddenErr, "forbidden")

	plainListed, err := service.ListMailboxesForCaller(plainCaller, ListMailboxesInput{})
	require.NoError(t, err)
	for _, listedMailbox := range plainListed.Mailboxes {
		assert.Nil(t, listedMailbox.LobbyUnreadCount)
		assert.Nil(t, listedMailbox.LobbyUnreadMentionCount)
	}

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(0), state.Tasks[residentTaskID].LastReadRoomSequence)
		assert.Equal(t, int64(0), state.Instances[residentInstanceID].LastReadRoomSequence)
		assert.Empty(t, state.Runs[residentRunID].DeliveredRoomSequences)
		assert.Equal(t, int64(0), state.Attachments["att-coord"].LastReadRoomSequence)
		assert.Equal(t, int64(2), state.Mailboxes[residentIdentityBefore.ID].LobbyReadSequence)
		return nil
	}))
}

func TestLobbyCursor_AccessGrantScopeRestrictionsOnUnreadCounts(t *testing.T) {
	service, _, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)

	alphaMailbox, err := service.RegisterClientMailbox("client-scoped", "sess-scoped", &protocol.ClientMailRegistration{
		RequestedName: "scoped-agent",
		Host:          "fabrica",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"main", "orchestra"}, alphaMailbox.Channels)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "scope-1",
		Channel:        "main",
		Kind:           "question",
		Body:           "@scoped-agent check main",
	})
	require.NoError(t, err)
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "scope-2",
		Channel:        "orchestra",
		Kind:           "question",
		Body:           "@scoped-agent check orchestra",
	})
	require.NoError(t, err)

	// 1. Caller restricted to another thread cannot discover lobby unread counts via get_mail_identity or list_mailboxes.
	otherThreadScope := &protocol.AccessGrantScope{
		Operations: []string{protocol.AccessOpRead},
		ThreadIDs:  []string{"thread-work-only"},
	}
	restrictedThreadCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-scoped",
		SessionID: "sess-scoped",
		Scope:     otherThreadScope,
	}

	restrictedIdentity, err := service.GetMailIdentity(restrictedThreadCaller)
	require.NoError(t, err)
	assert.Nil(t, restrictedIdentity.LobbyUnreadCount)
	assert.Nil(t, restrictedIdentity.LobbyUnreadMentionCount)

	restrictedList, err := service.ListMailboxesForCaller(restrictedThreadCaller, ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, restrictedList.Mailboxes, 1)
	assert.Nil(t, restrictedList.Mailboxes[0].LobbyUnreadCount)
	assert.Nil(t, restrictedList.Mailboxes[0].LobbyUnreadMentionCount)

	// 2. Caller allowed on lobby but restricted to channel "main" sees counts only for "main", not "orchestra".
	mainOnlyScope := &protocol.AccessGrantScope{
		Operations:   []string{protocol.AccessOpRead},
		ThreadIDs:    []string{protocol.LobbyThreadID},
		RoomChannels: []string{"main"},
	}
	mainOnlyCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-scoped",
		SessionID: "sess-scoped",
		Scope:     mainOnlyScope,
	}

	mainOnlyIdentity, err := service.GetMailIdentity(mainOnlyCaller)
	require.NoError(t, err)
	require.NotNil(t, mainOnlyIdentity.LobbyUnreadCount)
	require.NotNil(t, mainOnlyIdentity.LobbyUnreadMentionCount)
	assert.Equal(t, 1, *mainOnlyIdentity.LobbyUnreadCount)
	assert.Equal(t, 1, *mainOnlyIdentity.LobbyUnreadMentionCount)

	mainOnlyList, err := service.ListMailboxesForCaller(mainOnlyCaller, ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, mainOnlyList.Mailboxes, 1)
	require.NotNil(t, mainOnlyList.Mailboxes[0].LobbyUnreadCount)
	require.NotNil(t, mainOnlyList.Mailboxes[0].LobbyUnreadMentionCount)
	assert.Equal(t, 1, *mainOnlyList.Mailboxes[0].LobbyUnreadCount)
	assert.Equal(t, 1, *mainOnlyList.Mailboxes[0].LobbyUnreadMentionCount)
}

func TestLobbyCursor_SharedClientIDAndHandleAcrossHostsTracksAuthorshipPerMailbox(t *testing.T) {
	service, _, _ := openTestLobbyCursorService(t, ServiceModeRelay)

	fabricaMailbox, err := service.RegisterClientMailbox("shared-client", "sess-fabrica", &protocol.ClientMailRegistration{
		RequestedName: "reviewer",
		Host:          "fabrica",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	bunkerMailbox, err := service.RegisterClientMailbox("shared-client", "sess-bunker", &protocol.ClientMailRegistration{
		RequestedName: "reviewer",
		Host:          "bunker",
		Repository:    "Orchestra",
	})
	require.NoError(t, err)
	require.NotEqual(t, fabricaMailbox.ID, bunkerMailbox.ID)
	require.Equal(t, "reviewer", fabricaMailbox.Handle)
	require.Equal(t, "reviewer", bunkerMailbox.Handle)

	fabricaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "shared-client", SessionID: "sess-fabrica"}
	bunkerCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "shared-client", SessionID: "sess-bunker"}

	// Bunker posts mentioning @reviewer -> bunker excludes its own post, while fabrica counts it as unread and mentioned.
	_, err = service.PostRoomMessage(bunkerCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "shared-1",
		Channel:        "main",
		Kind:           "question",
		Body:           "@reviewer please confirm from fabrica",
	})
	require.NoError(t, err)

	bunkerIdentity, err := service.GetMailIdentity(bunkerCaller)
	require.NoError(t, err)
	require.NotNil(t, bunkerIdentity.LobbyUnreadCount)
	require.NotNil(t, bunkerIdentity.LobbyUnreadMentionCount)
	assert.Equal(t, 0, *bunkerIdentity.LobbyUnreadCount)
	assert.Equal(t, 0, *bunkerIdentity.LobbyUnreadMentionCount)

	fabricaIdentity, err := service.GetMailIdentity(fabricaCaller)
	require.NoError(t, err)
	require.NotNil(t, fabricaIdentity.LobbyUnreadCount)
	require.NotNil(t, fabricaIdentity.LobbyUnreadMentionCount)
	assert.Equal(t, 1, *fabricaIdentity.LobbyUnreadCount)
	assert.Equal(t, 1, *fabricaIdentity.LobbyUnreadMentionCount)
}
