package orchestrator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestInboxCheckpoint_OfflineReclaimAndScope(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	identity := &protocol.ClientMailRegistration{Host: "work", RequestedName: "alice", PushCapable: true, CheckpointHook: true}
	mailbox, err := service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	require.True(t, mailbox.PushCapable)
	require.True(t, mailbox.CheckpointHook)
	identity.PushCapable = false
	identity.CheckpointHook = false
	updated, err := service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	assert.False(t, updated.PushCapable)
	assert.False(t, updated.CheckpointHook)
	identity.PushCapable = true
	identity.CheckpointHook = true
	updated, err = service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	assert.True(t, updated.PushCapable)
	assert.True(t, updated.CheckpointHook)
	service.DisconnectClientMailbox("old")
	offline, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, offline.Mailboxes, 1)
	assert.False(t, offline.Mailboxes[0].PushCapable)
	assert.False(t, offline.Mailboxes[0].CheckpointHook)

	for index := range protocol.DefaultMailReadLimit + 1 {
		message, err := service.SendMail(operator, SendMailInput{
			To: mailbox.Address, IdempotencyKey: strconv.Itoa(index), Body: "Offline question",
		})
		require.NoError(t, err)
		assert.Empty(t, message.Message.DeliveredPushAt)
		assert.Equal(t, protocol.DeliveryModeOffline, message.Message.DeliveryMode)
	}
	identity.PushCapable = false
	identity.CheckpointHook = false
	reclaimed, err := service.RegisterClientMailbox("client", "new", identity)
	require.NoError(t, err)
	require.Equal(t, mailbox.ID, reclaimed.ID)
	assert.False(t, reclaimed.PushCapable)
	assert.False(t, reclaimed.CheckpointHook)
	session := &orchestratorClientSession{clientID: "client", sessionID: "new"}
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client", SessionID: "new"}
	assert.Nil(t, service.inboxCheckpoint(&orchestratorClientSession{clientID: "client", sessionID: "old"}))
	_, err = service.ReadMail(caller, ReadMailInput{Limit: 1})
	require.NoError(t, err)
	fresh, err := service.SendMail(operator, SendMailInput{
		To: mailbox.Address, IdempotencyKey: "fresh", Body: "Latest", Wake: new(false),
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeNotRequested, fresh.Message.DeliveryMode)

	post := func(author CallerIdentity, channel, kind, body string, wake *bool) int64 {
		t.Helper()
		result, err := service.PostRoomMessage(author, PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, Channel: channel, Kind: kind, IdempotencyKey: body, Body: body, Wake: wake,
		})
		require.NoError(t, err)
		return result.Message.Sequence
	}
	lastMain := post(operator, "main", "question", "Any takers?", nil)
	mention := post(operator, "other", "decision", "@alice check this", nil)
	passiveMention := post(operator, "other", "decision", "@alice passive note", new(false))
	post(operator, "other", "question", "Unsubscribed", nil)
	post(operator, "main", "decision", "Routine activity", nil)
	post(caller, "main", "question", "My own question", nil)
	assert.Equal(t, &protocol.InboxCheckpoint{
		MailboxID:          mailbox.ID,
		MailCount:          protocol.DefaultMailReadLimit + 1,
		MailSequence:       fresh.Message.Sequence,
		WakeMailSequence:   fresh.Message.Sequence - 1,
		FirstLobbySequence: lastMain,
		LobbyCount:         3,
		LobbySequence:      passiveMention,
		WakeLobbySequence:  mention,
	}, service.inboxCheckpoint(session))

	session.scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead}, RoomChannels: []string{"main"}}
	scoped := service.inboxCheckpoint(session)
	require.NotNil(t, scoped)
	assert.Equal(t, 1, scoped.LobbyCount)
	assert.Equal(t, lastMain, scoped.LobbySequence)
	assert.Equal(t, lastMain, scoped.WakeLobbySequence)
	session.scope.ThreadIDs = []string{"other-thread"}
	scoped = service.inboxCheckpoint(session)
	require.NotNil(t, scoped)
	assert.Zero(t, scoped.LobbyCount)
	assert.Zero(t, scoped.WakeLobbySequence)
	session.scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpPost}}
	assert.Nil(t, service.inboxCheckpoint(session))
	session.scope = nil
	session.grantID = "missing"
	assert.Nil(t, service.inboxCheckpoint(session))
	session.grantID = ""

	read, err := service.ReadMail(caller, ReadMailInput{Limit: protocol.MaximumMailReadLimit, UnreadOnly: true})
	require.NoError(t, err)
	assert.Len(t, read.Messages, protocol.DefaultMailReadLimit+1)
	_, err = service.ReadRoom(caller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	assert.Nil(t, service.inboxCheckpoint(session))
}

func TestDeliveryMode_TableAndMailAndLobbyAndIdentity(t *testing.T) {
	testCases := []struct {
		name          string
		mailbox       protocol.AgentMailbox
		wakeRequested bool
		expected      protocol.DeliveryMode
	}{
		{
			name:          "not requested wins over tool_hook",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "online", CheckpointHook: true, PushCapable: true},
			wakeRequested: false,
			expected:      protocol.DeliveryModeNotRequested,
		},
		{
			name:          "not requested wins over wake_task",
			mailbox:       protocol.AgentMailbox{Kind: "instance", Status: "idle"},
			wakeRequested: false,
			expected:      protocol.DeliveryModeNotRequested,
		},
		{
			name:          "tool_hook wins over channel when both present",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "online", CheckpointHook: true, PushCapable: true},
			wakeRequested: true,
			expected:      protocol.DeliveryModeToolHook,
		},
		{
			name:          "tool_hook without channel",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "online", CheckpointHook: true},
			wakeRequested: true,
			expected:      protocol.DeliveryModeToolHook,
		},
		{
			name:          "channel when pushCapable and no hook",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "online", PushCapable: true},
			wakeRequested: true,
			expected:      protocol.DeliveryModeChannel,
		},
		{
			name:          "orchestra_call when online with neither",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "online"},
			wakeRequested: true,
			expected:      protocol.DeliveryModeOrchestraCall,
		},
		{
			name:          "offline mcp-session",
			mailbox:       protocol.AgentMailbox{Kind: "mcp-session", Status: "offline", CheckpointHook: true, PushCapable: true},
			wakeRequested: true,
			expected:      protocol.DeliveryModeOffline,
		},
		{
			name:          "wake_task idle instance",
			mailbox:       protocol.AgentMailbox{Kind: "instance", Status: "idle"},
			wakeRequested: true,
			expected:      protocol.DeliveryModeWakeTask,
		},
		{
			name:          "wake_task busy instance",
			mailbox:       protocol.AgentMailbox{Kind: "instance", Status: "busy"},
			wakeRequested: true,
			expected:      protocol.DeliveryModeWakeTask,
		},
		{
			name:          "offline released instance",
			mailbox:       protocol.AgentMailbox{Kind: "instance", Status: "released"},
			wakeRequested: true,
			expected:      protocol.DeliveryModeOffline,
		},
		{
			name:          "offline operator",
			mailbox:       protocol.AgentMailbox{Kind: "operator", Status: "online"},
			wakeRequested: true,
			expected:      protocol.DeliveryModeOffline,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, deliveryModeForMailbox(testCase.mailbox, testCase.wakeRequested))
		})
	}
}

func TestDeliveryMode_SendMailLobbyReplayAndIdentityHints(t *testing.T) {
	service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}

	// Connect a real WS session with both PushCapable and CheckpointHook so push delivery is verified end-to-end.
	hookSession := connectTestLobbySession(t, server, "lobby-notify-secret", "client-hook", "sess-hook", &protocol.ClientMailRegistration{
		RequestedName:  "hooked",
		Host:           "work",
		Harness:        "codex-mcp-client",
		PushCapable:    true,
		CheckpointHook: true,
	})
	defer hookSession.close()
	hookAndChannel := hookSession.mailbox

	channelOnly, err := service.RegisterClientMailbox("client-chan", "sess-chan", &protocol.ClientMailRegistration{
		RequestedName: "chanonly",
		Host:          "work",
		Harness:       "claude-code",
		PushCapable:   true,
	})
	require.NoError(t, err)

	orchestraOnly, err := service.RegisterClientMailbox("client-orch", "sess-orch", &protocol.ClientMailRegistration{
		RequestedName: "orchonly",
		Host:          "work",
		Harness:       "codex-mcp-client",
	})
	require.NoError(t, err)

	offlineAgent, err := service.RegisterClientMailbox("client-off", "sess-off", &protocol.ClientMailRegistration{
		RequestedName: "offagent",
		Host:          "work",
		Harness:       "claude-code",
	})
	require.NoError(t, err)
	service.DisconnectClientMailbox("sess-off")

	// Seed a resident instance mailbox.
	nowText := service.nowUTC()
	var residentMailbox protocol.AgentMailbox
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Threads["thread-res"] = protocol.Thread{ID: "thread-res", Title: "Resident", Status: "open", CreatedAt: nowText, UpdatedAt: nowText}
		state.Instances["inst-res"] = protocol.AgentInstance{ID: "inst-res", ThreadID: "thread-res", Status: "idle", CreatedAt: nowText, UpdatedAt: nowText}
		state.Allocations["alloc-res"] = protocol.InstanceAllocation{ID: "alloc-res", InstanceID: "inst-res", NodeID: "node-1", HarnessID: "codex-cli", Status: "active", CreatedAt: nowText, UpdatedAt: nowText}
		residentMailbox = service.ensureInstanceMailboxInState(state, state.Instances["inst-res"], state.Allocations["alloc-res"], nowText)
		return nil
	})
	require.NoError(t, err)

	// Send mail to hookAndChannel: deliveryMode is tool_hook, AND push is still attempted (DeliveredPushAt set).
	sentHook, err := service.SendMail(operator, SendMailInput{
		IdempotencyKey: "send-hook",
		To:             hookAndChannel.Address,
		Body:           "Hello hooked",
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeToolHook, sentHook.DeliveryMode)
	assert.Equal(t, protocol.DeliveryModeToolHook, sentHook.Message.DeliveryMode)
	assert.NotEmpty(t, sentHook.Message.DeliveredPushAt, "tool_hook session with channel still receives push attempt")

	select {
	case pushed := <-hookSession.incoming:
		assert.Equal(t, "mail.received", pushed.Type)
		require.NotNil(t, pushed.Mail)
		assert.Equal(t, sentHook.Message.ID, pushed.Mail.Message.ID)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "expected mail.received push on tool_hook session with channel support")
	}

	// Disconnect hookAndChannel and replay the send: original deliveryMode is preserved.
	service.DisconnectClientMailbox("sess-hook")
	replayedHook, err := service.SendMail(operator, SendMailInput{
		IdempotencyKey: "send-hook",
		To:             hookAndChannel.Address,
		Body:           "Hello hooked",
	})
	require.NoError(t, err)
	assert.True(t, replayedHook.Replayed)
	assert.Equal(t, protocol.DeliveryModeToolHook, replayedHook.DeliveryMode)
	assert.Equal(t, protocol.DeliveryModeToolHook, replayedHook.Message.DeliveryMode)

	// Re-register hookAndChannel online for lobby test.
	_, err = service.RegisterClientMailbox("client-hook", "sess-hook", &protocol.ClientMailRegistration{
		RequestedName:  "hooked",
		Host:           "work",
		Harness:        "codex-mcp-client",
		PushCapable:    true,
		CheckpointHook: true,
	})
	require.NoError(t, err)

	sentChan, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "send-chan", To: channelOnly.Address, Body: "Hi"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeChannel, sentChan.Message.DeliveryMode)

	sentOrch, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "send-orch", To: orchestraOnly.Address, Body: "Hi"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, sentOrch.Message.DeliveryMode)

	sentOff, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "send-off", To: offlineAgent.Address, Body: "Hi"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeOffline, sentOff.Message.DeliveryMode)

	sentWake, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "send-wake", To: residentMailbox.Address, Body: "Hi"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeWakeTask, sentWake.Message.DeliveryMode)

	sentNoWake, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "send-nowake", To: orchestraOnly.Address, Body: "Hi", Wake: new(false)})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeNotRequested, sentNoWake.Message.DeliveryMode)

	// Lobby post targeting all 5 mailboxes (including offline and resident).
	lobbyPost, err := service.PostRoomMessage(operator, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-all-modes",
		Channel:        "main",
		Kind:           "question",
		Body:           "Status check?",
	})
	require.NoError(t, err)
	assert.Equal(t, 5, lobbyPost.NotifiedMailboxesTotal)
	modesByAddress := map[string]protocol.DeliveryMode{}
	for _, entry := range lobbyPost.NotifiedMailboxes {
		modesByAddress[entry.Address] = entry.DeliveryMode
	}
	assert.Equal(t, protocol.DeliveryModeToolHook, modesByAddress[hookAndChannel.Address])
	assert.Equal(t, protocol.DeliveryModeChannel, modesByAddress[channelOnly.Address])
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, modesByAddress[orchestraOnly.Address])
	assert.Equal(t, protocol.DeliveryModeOffline, modesByAddress[offlineAgent.Address])
	assert.Equal(t, protocol.DeliveryModeWakeTask, modesByAddress[residentMailbox.Address])

	// Replay omits notifiedMailboxes and notifiedMailboxesTotal.
	replayedPost, err := service.PostRoomMessage(operator, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-all-modes",
		Channel:        "main",
		Kind:           "question",
		Body:           "Status check?",
	})
	require.NoError(t, err)
	assert.True(t, replayedPost.Replayed)
	assert.Empty(t, replayedPost.NotifiedMailboxes)
	assert.Zero(t, replayedPost.NotifiedMailboxesTotal)

	// Lobby post with wake: false reports not_requested for targeted members.
	passivePost, err := service.PostRoomMessage(operator, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-nowake",
		Channel:        "main",
		Kind:           "decision",
		Body:           fmt.Sprintf("@%s @%s FYI", hookAndChannel.Handle, offlineAgent.Handle),
		Wake:           new(false),
	})
	require.NoError(t, err)
	assert.Equal(t, 2, passivePost.NotifiedMailboxesTotal)
	for _, entry := range passivePost.NotifiedMailboxes {
		assert.Equal(t, protocol.DeliveryModeNotRequested, entry.DeliveryMode)
	}

	// Register 6 more online agents so total targeted exceeds cap of 8.
	for index := range 6 {
		_, err = service.RegisterClientMailbox(fmt.Sprintf("extra-%d", index), fmt.Sprintf("sess-extra-%d", index), &protocol.ClientMailRegistration{
			RequestedName: fmt.Sprintf("extra%d", index),
			Host:          "work",
		})
		require.NoError(t, err)
	}
	cappedPost, err := service.PostRoomMessage(operator, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-capped",
		Channel:        "main",
		Kind:           "question",
		Body:           "Question for everyone?",
	})
	require.NoError(t, err)
	assert.Equal(t, 11, cappedPost.NotifiedMailboxesTotal)
	assert.Len(t, cappedPost.NotifiedMailboxes, 8)

	// Verify get_mail_identity returns deliveryMode and one-sentence install hint for Codex/Claude.
	checkIdentity := func(caller CallerIdentity) MailIdentityResult {
		t.Helper()
		raw, callErr := service.ExecuteOrchestratorTool(t.Context(), caller, "get_mail_identity", json.RawMessage(`{}`))
		require.NoError(t, callErr)
		var decoded MailIdentityResult
		require.NoError(t, json.Unmarshal(raw, &decoded))
		return decoded
	}

	hookedID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-hook", SessionID: "sess-hook"})
	assert.Equal(t, protocol.DeliveryModeToolHook, hookedID.DeliveryMode)
	assert.Empty(t, hookedID.DeliveryHint)

	codexOrchID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-orch", SessionID: "sess-orch"})
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, codexOrchID.DeliveryMode)
	assert.Contains(t, codexOrchID.DeliveryHint, "orchestra mcp install --harness codex --checkpoint-hook")

	claudeChanID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-chan", SessionID: "sess-chan"})
	assert.Equal(t, protocol.DeliveryModeChannel, claudeChanID.DeliveryMode)
	assert.Contains(t, claudeChanID.DeliveryHint, "unconfirmed")
	assert.Contains(t, claudeChanID.DeliveryHint, "orchestra mcp install --harness claude --checkpoint-hook")

	_, err = service.RegisterClientMailbox("client-opencode-orch", "sess-opencode-orch", &protocol.ClientMailRegistration{
		RequestedName: "ocor",
		Host:          "work",
		Harness:       "opencode",
	})
	require.NoError(t, err)
	openCodeOrchID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-opencode-orch", SessionID: "sess-opencode-orch"})
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, openCodeOrchID.DeliveryMode)
	assert.Contains(t, openCodeOrchID.DeliveryHint, "orchestra mcp install --harness opencode --checkpoint-hook")

	_, err = service.RegisterClientMailbox("client-opencode-chan", "sess-opencode-chan", &protocol.ClientMailRegistration{
		RequestedName: "occh",
		Host:          "work",
		Harness:       "opencode",
		PushCapable:   true,
	})
	require.NoError(t, err)
	openCodeChanID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-opencode-chan", SessionID: "sess-opencode-chan"})
	assert.Equal(t, protocol.DeliveryModeChannel, openCodeChanID.DeliveryMode)
	assert.Contains(t, openCodeChanID.DeliveryHint, "unconfirmed")
	assert.Contains(t, openCodeChanID.DeliveryHint, "orchestra mcp install --harness opencode --checkpoint-hook")

	_, err = service.RegisterClientMailbox("client-opencode-hook", "sess-opencode-hook", &protocol.ClientMailRegistration{
		RequestedName:  "ochk",
		Host:           "work",
		Harness:        "opencode",
		CheckpointHook: true,
	})
	require.NoError(t, err)
	openCodeHookID := checkIdentity(CallerIdentity{Kind: "orchestrator-client", ClientID: "client-opencode-hook", SessionID: "sess-opencode-hook"})
	assert.Equal(t, protocol.DeliveryModeToolHook, openCodeHookID.DeliveryMode)
	assert.Empty(t, openCodeHookID.DeliveryHint)
}

func TestRecordInboxHint_OwnershipOnceOnlyAndNoSubjectOrBodyLogged(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	var logBuffer bytes.Buffer
	logger := activitylog.New(activitylog.Options{
		Writer: &logBuffer,
		Level:  activitylog.LevelDebug,
		Format: activitylog.FormatText,
	})
	service, err := NewService(ServiceOptions{
		Store:  openedStore,
		Logger: logger,
	})
	require.NoError(t, err)
	defer service.Close()

	ownerMailbox, err := service.RegisterClientMailbox("owner-client", "owner-sess", &protocol.ClientMailRegistration{
		RequestedName: "owner",
		Host:          "work",
	})
	require.NoError(t, err)
	otherMailbox, err := service.RegisterClientMailbox("other-client", "other-sess", &protocol.ClientMailRegistration{
		RequestedName: "other",
		Host:          "work",
	})
	require.NoError(t, err)

	const secretSubject = "PRIVATE_SUBJECT_DO_NOT_LOG_98765"
	const secretBody = "PRIVATE_BODY_DO_NOT_LOG_54321"
	senderCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "other-client", SessionID: "other-sess"}
	firstMail, err := service.SendMail(senderCaller, SendMailInput{
		IdempotencyKey: "hint-mail-1",
		To:             ownerMailbox.Address,
		Subject:        secretSubject,
		Body:           secretBody,
	})
	require.NoError(t, err)
	secondMail, err := service.SendMail(senderCaller, SendMailInput{
		IdempotencyKey: "hint-mail-2",
		To:             ownerMailbox.Address,
		Subject:        secretSubject + "-2",
		Body:           secretBody + "-2",
	})
	require.NoError(t, err)

	otherSession := &orchestratorClientSession{clientID: "other-client", sessionID: "other-sess"}
	ownerSession := &orchestratorClientSession{clientID: "owner-client", sessionID: "owner-sess"}

	// Non-owner session is rejected and stamps nothing.
	err = service.recordInboxHint(otherSession, &protocol.InboxHintReport{
		MailboxID:    ownerMailbox.ID,
		MailSequence: secondMail.Message.Sequence,
		Via:          protocol.HintViaToolHook,
	})
	assertOperationErrorCode(t, err, "forbidden")

	// Revoked grant session is rejected and stamps nothing.
	revokedSession := &orchestratorClientSession{clientID: "owner-client", sessionID: "owner-sess", grantID: "revoked-grant"}
	err = service.recordInboxHint(revokedSession, &protocol.InboxHintReport{
		MailboxID:    ownerMailbox.ID,
		MailSequence: secondMail.Message.Sequence,
		Via:          protocol.HintViaToolHook,
	})
	assertOperationErrorCode(t, err, "forbidden")

	sentBefore, err := service.ReadMail(senderCaller, ReadMailInput{Box: "sent"})
	require.NoError(t, err)
	require.Len(t, sentBefore.Messages, 2)
	for _, message := range sentBefore.Messages {
		assert.Empty(t, message.HintedAt)
		assert.Empty(t, message.HintedVia)
	}

	// Owner stamps mail #1 via tool_hook.
	require.NoError(t, service.recordInboxHint(ownerSession, &protocol.InboxHintReport{
		MailboxID:     ownerMailbox.ID,
		MailSequence:  firstMail.Message.Sequence,
		LobbySequence: 4,
		Via:           protocol.HintViaToolHook,
	}))

	// Owner later stamps through mail #2 via tool_result: mail #1 keeps original hintedAt/hintedVia; mail #2 gets tool_result.
	require.NoError(t, service.recordInboxHint(ownerSession, &protocol.InboxHintReport{
		MailboxID:    ownerMailbox.ID,
		MailSequence: secondMail.Message.Sequence,
		Via:          protocol.HintViaToolResult,
	}))

	sentAfter, err := service.ReadMail(senderCaller, ReadMailInput{Box: "sent"})
	require.NoError(t, err)
	require.Len(t, sentAfter.Messages, 2)
	byID := map[string]protocol.MailMessage{}
	for _, message := range sentAfter.Messages {
		byID[message.ID] = message
	}
	assert.NotEmpty(t, byID[firstMail.Message.ID].HintedAt)
	assert.Equal(t, protocol.HintViaToolHook, byID[firstMail.Message.ID].HintedVia)
	assert.False(t, byID[firstMail.Message.ID].Read)

	assert.NotEmpty(t, byID[secondMail.Message.ID].HintedAt)
	assert.Equal(t, protocol.HintViaToolResult, byID[secondMail.Message.ID].HintedVia)
	assert.False(t, byID[secondMail.Message.ID].Read)
	assert.NotEqual(t, ownerMailbox.ID, otherMailbox.ID)

	// Verify NO log entry contains the mail subject or body.
	logs := logBuffer.String()
	assert.NotContains(t, logs, secretSubject)
	assert.NotContains(t, logs, secretBody)
	assert.Contains(t, logs, ownerMailbox.ID)
	assert.Contains(t, logs, protocol.HintViaToolHook)
}
