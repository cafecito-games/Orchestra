package protocol_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMailAddressNormalizationAndParsing(t *testing.T) {
	handleCases := []struct {
		name     string
		raw      string
		expected string
		valid    bool
	}{
		{name: "simple handle", raw: "claude1234", expected: "claude1234", valid: true},
		{name: "uppercase trimmed", raw: "  Auth-API_2.0  ", expected: "auth-api_2.0", valid: true},
		{name: "single character", raw: "a", expected: "a", valid: true},
		{name: "empty", raw: "   ", expected: "", valid: false},
		{name: "leading hyphen rejected", raw: "-claude", expected: "", valid: false},
		{name: "trailing dot rejected", raw: "claude.", expected: "", valid: false},
		{name: "contains at symbol rejected", raw: "claude@fabrica", expected: "", valid: false},
		{name: "secret-like handle rejected", raw: "sk-ant-api03-1234567890abcdef", expected: "", valid: false},
		{name: "exceeds max length rejected", raw: strings.Repeat("a", protocol.MailHandleMaximumBytes+1), expected: "", valid: false},
	}

	for _, testCase := range handleCases {
		t.Run(testCase.name, func(t *testing.T) {
			normalized, ok := protocol.NormalizeMailHandle(testCase.raw)
			assert.Equal(t, testCase.valid, ok)
			assert.Equal(t, testCase.expected, normalized)
		})
	}

	assert.Equal(t, "fabrica", protocol.NormalizeHostnameSlug("Fabrica.local"))
	assert.Equal(t, "bunker-node-1", protocol.NormalizeHostnameSlug("Bunker Node 1.lan"))
	assert.Equal(t, "local", protocol.NormalizeHostnameSlug("..."))

	assert.Equal(t, "claude", protocol.NormalizeHarnessMailSlug("claude-code"))
	assert.Equal(t, "claude", protocol.NormalizeHarnessMailSlug("claude-cli"))
	assert.Equal(t, "codex", protocol.NormalizeHarnessMailSlug("codex-mcp-client"))
	assert.Equal(t, "opencode", protocol.NormalizeHarnessMailSlug("opencode-cli"))
	assert.Equal(t, "antigravity", protocol.NormalizeHarnessMailSlug("agy"))
	assert.Equal(t, "cursor", protocol.NormalizeHarnessMailSlug("Cursor Agent"))
	assert.Equal(t, "gemini", protocol.NormalizeHarnessMailSlug("gemini-cli"))
	assert.Equal(t, "agent", protocol.NormalizeHarnessMailSlug("orchestra"))
	assert.Equal(t, "agent", protocol.NormalizeHarnessMailSlug("mcp-client-a1b2c3d4"))
	assert.Equal(t, "custom-runner", protocol.NormalizeHarnessMailSlug("Custom Runner"))

	sanitized, ok := protocol.SanitizeMailHandle("Auth API Reviewer #2")
	require.True(t, ok)
	assert.Equal(t, "auth-api-reviewer-2", sanitized)

	formatted, err := protocol.FormatMailAddress("Claude1234", "Fabrica")
	require.NoError(t, err)
	assert.Equal(t, "claude1234@fabrica", formatted)

	parsedHandle, parsedHost, parsedAddress, ok := protocol.ParseMailAddress(" Codex345@Bunker ")
	require.True(t, ok)
	assert.Equal(t, "codex345", parsedHandle)
	assert.Equal(t, "bunker", parsedHost)
	assert.Equal(t, "codex345@bunker", parsedAddress)

	_, _, _, ok = protocol.ParseMailAddress("missing-host")
	assert.False(t, ok)
	_, _, _, ok = protocol.ParseMailAddress("two@at@signs")
	assert.False(t, ok)

	renameHandle, renameHost, renameAddress, err := protocol.NormalizeRenameTarget("Auth-Worker", "Fabrica")
	require.NoError(t, err)
	assert.Equal(t, "auth-worker", renameHandle)
	assert.Equal(t, "fabrica", renameHost)
	assert.Equal(t, "auth-worker@fabrica", renameAddress)

	renameHandle, renameHost, renameAddress, err = protocol.NormalizeRenameTarget("Reviewer@Bunker", "fabrica")
	require.NoError(t, err)
	assert.Equal(t, "reviewer", renameHandle)
	assert.Equal(t, "bunker", renameHost)
	assert.Equal(t, "reviewer@bunker", renameAddress)

	_, _, _, err = protocol.NormalizeRenameTarget("", "fabrica")
	require.Error(t, err)
	_, _, _, err = protocol.NormalizeRenameTarget("bad name!", "fabrica")
	require.Error(t, err)
}

func TestIsLobbyMemberMailbox(t *testing.T) {
	testCases := []struct {
		name     string
		kind     string
		expected bool
	}{
		{name: "mcp session is a lobby member", kind: "mcp-session", expected: true},
		{name: "instance is a lobby member", kind: "instance", expected: true},
		{name: "operator is not a lobby member", kind: "operator", expected: false},
		{name: "empty kind is not a lobby member", kind: "", expected: false},
		{name: "unknown kind is not a lobby member", kind: "task-run", expected: false},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, protocol.IsLobbyMemberMailbox(protocol.AgentMailbox{Kind: testCase.kind}))
		})
	}
}

func TestSetStatusToolCatalogMembership(t *testing.T) {
	assert.True(t, protocol.IsOrchestratorToolName("set_status"))
	assert.True(t, protocol.IsRelayToolName("set_status"))
	assert.True(t, protocol.IsHubToolName("set_status"))
	assert.False(t, protocol.IsDelegationHubToolName("set_status"))
}

func TestMailboxAndRegistrationJSONRoundTripAndBackwardCompatibility(t *testing.T) {
	unreadCount := 4
	unreadMentionCount := 2
	populatedMailbox := protocol.AgentMailbox{
		ID:                      "mbox-1",
		Address:                 "claude1234@fabrica",
		Handle:                  "claude1234",
		Host:                    "fabrica",
		Kind:                    "mcp-session",
		Status:                  "online",
		Summary:                 "Implementing issue #55",
		Repository:              "Orchestra",
		Branch:                  "issue-55",
		Channels:                []string{"main", "orchestra", "qa"},
		LobbyReadSequence:       9,
		LobbyUnreadCount:        &unreadCount,
		LobbyUnreadMentionCount: &unreadMentionCount,
		CreatedAt:               "2026-12-21T15:00:00Z",
		UpdatedAt:               "2026-12-21T15:00:00Z",
		LastSeenAt:              "2026-12-21T15:00:00Z",
	}
	encodedMailbox, err := json.Marshal(populatedMailbox)
	require.NoError(t, err)

	var decodedMailbox protocol.AgentMailbox
	require.NoError(t, json.Unmarshal(encodedMailbox, &decodedMailbox))
	assert.Equal(t, populatedMailbox, decodedMailbox)

	zeroCount := 0
	zeroCountsMailbox := protocol.AgentMailbox{
		ID:                      "mbox-zero",
		Address:                 "codex@fabrica",
		Handle:                  "codex",
		Host:                    "fabrica",
		Kind:                    "mcp-session",
		Status:                  "online",
		LobbyReadSequence:       3,
		LobbyUnreadCount:        &zeroCount,
		LobbyUnreadMentionCount: &zeroCount,
		CreatedAt:               "2026-12-21T15:00:00Z",
		UpdatedAt:               "2026-12-21T15:00:00Z",
		LastSeenAt:              "2026-12-21T15:00:00Z",
	}
	encodedZeroCounts, err := json.Marshal(zeroCountsMailbox)
	require.NoError(t, err)
	var zeroCountsMap map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encodedZeroCounts, &zeroCountsMap))
	assert.Equal(t, "3", string(zeroCountsMap["lobbyReadSequence"]))
	assert.Contains(t, zeroCountsMap, "lobbyUnreadCount")
	assert.Equal(t, "0", string(zeroCountsMap["lobbyUnreadCount"]))
	assert.Contains(t, zeroCountsMap, "lobbyUnreadMentionCount")
	assert.Equal(t, "0", string(zeroCountsMap["lobbyUnreadMentionCount"]))

	minimalMailbox := protocol.AgentMailbox{
		ID:         "mbox-2",
		Address:    "operator@fabrica",
		Handle:     "operator",
		Host:       "fabrica",
		Kind:       "operator",
		Status:     "online",
		CreatedAt:  "2026-12-21T15:00:00Z",
		UpdatedAt:  "2026-12-21T15:00:00Z",
		LastSeenAt: "2026-12-21T15:00:00Z",
	}
	encodedMinimal, err := json.Marshal(minimalMailbox)
	require.NoError(t, err)
	var minimalMap map[string]any
	require.NoError(t, json.Unmarshal(encodedMinimal, &minimalMap))
	assert.NotContains(t, minimalMap, "summary")
	assert.NotContains(t, minimalMap, "repository")
	assert.NotContains(t, minimalMap, "branch")
	assert.NotContains(t, minimalMap, "channels")
	assert.NotContains(t, minimalMap, "lobbyReadSequence")
	assert.NotContains(t, minimalMap, "lobbyUnreadCount")
	assert.NotContains(t, minimalMap, "lobbyUnreadMentionCount")

	legacyMailboxJSON := `{"id":"mbox-old","address":"legacy@local","handle":"legacy","host":"local","kind":"mcp-session","status":"online","unreadCount":0,"createdAt":"2026-12-21T15:00:00Z","updatedAt":"2026-12-21T15:00:00Z","lastSeenAt":"2026-12-21T15:00:00Z"}`
	var fromLegacyMailbox protocol.AgentMailbox
	require.NoError(t, json.Unmarshal([]byte(legacyMailboxJSON), &fromLegacyMailbox))
	assert.Equal(t, "legacy@local", fromLegacyMailbox.Address)
	assert.Empty(t, fromLegacyMailbox.Summary)
	assert.Empty(t, fromLegacyMailbox.Repository)
	assert.Empty(t, fromLegacyMailbox.Branch)
	assert.Empty(t, fromLegacyMailbox.Channels)
	assert.Equal(t, int64(0), fromLegacyMailbox.LobbyReadSequence)
	assert.Nil(t, fromLegacyMailbox.LobbyUnreadCount)
	assert.Nil(t, fromLegacyMailbox.LobbyUnreadMentionCount)

	populatedRegistration := protocol.ClientMailRegistration{
		RequestedName: "claude1234",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     "/workspaces/Orchestra",
		Repository:    "Orchestra",
		Branch:        "issue-55",
		PushCapable:   true,
		ProcessID:     1234,
	}
	encodedRegistration, err := json.Marshal(populatedRegistration)
	require.NoError(t, err)
	var decodedRegistration protocol.ClientMailRegistration
	require.NoError(t, json.Unmarshal(encodedRegistration, &decodedRegistration))
	assert.Equal(t, populatedRegistration, decodedRegistration)

	legacyRegistrationJSON := `{"requestedName":"legacy","host":"local","harness":"codex","workspace":"/tmp/work","pushCapable":true,"processId":42}`
	var fromLegacyRegistration protocol.ClientMailRegistration
	require.NoError(t, json.Unmarshal([]byte(legacyRegistrationJSON), &fromLegacyRegistration))
	assert.Equal(t, "legacy", fromLegacyRegistration.RequestedName)
	assert.Empty(t, fromLegacyRegistration.Repository)
	assert.Empty(t, fromLegacyRegistration.Branch)

	encodedLegacyRegistration, err := json.Marshal(fromLegacyRegistration)
	require.NoError(t, err)
	var legacyRegistrationMap map[string]any
	require.NoError(t, json.Unmarshal(encodedLegacyRegistration, &legacyRegistrationMap))
	assert.NotContains(t, legacyRegistrationMap, "repository")
	assert.NotContains(t, legacyRegistrationMap, "branch")
	assert.NotContains(t, legacyRegistrationMap, "checkpointHook")
}

func TestFormatDeliveryMode(t *testing.T) {
	testCases := []struct {
		mode     protocol.DeliveryMode
		expected string
	}{
		{mode: protocol.DeliveryModeToolHook, expected: "tool_hook"},
		{mode: protocol.DeliveryModeChannel, expected: "channel (unconfirmed)"},
		{mode: protocol.DeliveryModeOrchestraCall, expected: "orchestra_call"},
		{mode: protocol.DeliveryModeOffline, expected: "offline"},
		{mode: protocol.DeliveryModeWakeTask, expected: "wake_task"},
		{mode: protocol.DeliveryModeNotRequested, expected: "not_requested"},
		{mode: "", expected: "unknown"},
	}

	for _, testCase := range testCases {
		t.Run(string(testCase.mode), func(t *testing.T) {
			assert.Equal(t, testCase.expected, protocol.FormatDeliveryMode(testCase.mode))
		})
	}
}

func TestSenderDeliveryHint(t *testing.T) {
	testCases := []struct {
		mode     protocol.DeliveryMode
		expected string
	}{
		{mode: protocol.DeliveryModeToolHook, expected: "after its next tool call"},
		{mode: protocol.DeliveryModeChannel, expected: "unconfirmed"},
		{mode: protocol.DeliveryModeOrchestraCall, expected: "next Orchestra tool call"},
		{mode: protocol.DeliveryModeOffline, expected: "no live session"},
		{mode: protocol.DeliveryModeWakeTask},
		{mode: protocol.DeliveryModeNotRequested},
		{mode: ""},
	}

	for _, testCase := range testCases {
		t.Run(string(testCase.mode), func(t *testing.T) {
			hint := protocol.SenderDeliveryHint(testCase.mode)
			if testCase.expected == "" {
				assert.Empty(t, hint)
				return
			}
			assert.Contains(t, hint, testCase.expected)
		})
	}
}

func TestMailMessage_PushAttemptedAtReadsLegacyKey(t *testing.T) {
	testCases := []struct {
		name     string
		encoded  string
		expected string
	}{
		{name: "current key", encoded: `{"id":"mail-1","pushAttemptedAt":"2026-01-02T03:04:05Z"}`, expected: "2026-01-02T03:04:05Z"},
		{name: "legacy key", encoded: `{"id":"mail-1","deliveredPushAt":"2026-01-02T03:04:05Z"}`, expected: "2026-01-02T03:04:05Z"},
		{name: "current key wins", encoded: `{"id":"mail-1","deliveredPushAt":"old","pushAttemptedAt":"new"}`, expected: "new"},
		{name: "absent", encoded: `{"id":"mail-1"}`},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var message protocol.MailMessage
			require.NoError(t, json.Unmarshal([]byte(testCase.encoded), &message))
			assert.Equal(t, "mail-1", message.ID)
			assert.Equal(t, testCase.expected, message.PushAttemptedAt)

			encoded, err := json.Marshal(message)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "deliveredPushAt")
		})
	}
}

func TestDeriveHarnessSessionClientID(t *testing.T) {
	codexID, ok := protocol.DeriveHarnessSessionClientID("codex-mcp-client", "thread_secret_12345")
	require.True(t, ok)
	assert.True(t, protocol.IsIdentifier(codexID))
	assert.True(t, protocol.IsHarnessSessionClientID(codexID))
	assert.False(t, protocol.LooksSecretLike(codexID))
	assert.Equal(t, "agent", protocol.NormalizeHarnessMailSlug(codexID))
	assert.NotContains(t, codexID, "thread_secret_12345")

	sameCodexID, ok := protocol.DeriveHarnessSessionClientID("codex", "  thread_secret_12345  ")
	require.True(t, ok)
	assert.Equal(t, codexID, sameCodexID)

	claudeID, ok := protocol.DeriveHarnessSessionClientID("claude-code", "thread_secret_12345")
	require.True(t, ok)
	assert.NotEqual(t, codexID, claudeID, "different harnesses must produce distinct derived client IDs")

	otherThreadID, ok := protocol.DeriveHarnessSessionClientID("codex", "thread_secret_67890")
	require.True(t, ok)
	assert.NotEqual(t, codexID, otherThreadID)

	invalidCases := []struct {
		name      string
		harness   string
		sessionID string
	}{
		{name: "empty session ID", harness: "codex", sessionID: "   "},
		{name: "unknown generic harness", harness: "orchestra", sessionID: "sess-1"},
		{name: "empty harness", harness: "", sessionID: "sess-1"},
		{name: "unexpanded hook variable", harness: "claude", sessionID: "${session_id}"},
		{name: "embedded template placeholder", harness: "codex", sessionID: "prefix-${session_id}"},
		{name: "newline control character", harness: "antigravity", sessionID: "conv-1\nconv-2"},
		{name: "oversized session ID", harness: "opencode", sessionID: strings.Repeat("a", 257)},
	}
	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			derived, valid := protocol.DeriveHarnessSessionClientID(testCase.harness, testCase.sessionID)
			assert.False(t, valid)
			assert.Empty(t, derived)
		})
	}

	assert.False(t, protocol.IsHarnessSessionClientID(protocol.NewIdentifier("mcp-client")))
	assert.False(t, protocol.IsHarnessSessionClientID("mcp-client-hs-UPPERCASE0123456789abcdef0123456789abcdef0123456789abcdef01234"))
	assert.False(t, protocol.IsHarnessSessionClientID("mcp-client-hs-short"))
	assert.False(t, protocol.IsHarnessSessionClientID("explicit-client-id"))
}
