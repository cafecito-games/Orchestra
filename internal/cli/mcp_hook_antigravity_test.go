package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
)

func TestRunAntigravityPreInvocationHook(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	liveBridgePID := os.Getpid()
	hostPID := 55111
	expectedToken := "test-bridge-secret-token"

	var serverHits atomic.Int32
	var nextHint atomic.Value
	nextHint.Store(`[Orchestra] Unread mail: 1. Use read_mail({"unreadOnly":true}).`)
	var spoofPID atomic.Bool
	var failStatus atomic.Int32

	mockBridge := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		serverHits.Add(1)
		if request.Header.Get("Authorization") != "Bearer "+expectedToken {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		if code := failStatus.Load(); code != 0 {
			writer.WriteHeader(int(code))
			return
		}
		var req mcpbridge.AntigravityHookRequest
		if json.NewDecoder(request.Body).Decode(&req) != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		resp := mcpbridge.AntigravityHookResponse{
			BridgePID: liveBridgePID,
			HostPID:   req.HostPID,
			Hint:      nextHint.Load().(string),
		}
		if spoofPID.Load() {
			resp.BridgePID = liveBridgePID + 1
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(resp)
	}))
	t.Cleanup(mockBridge.Close)

	mockAddr := strings.TrimPrefix(mockBridge.URL, "http://")
	_, err := localstate.WriteAntigravityBridgeRecord(registryDir, localstate.AntigravityBridgeRecord{
		BridgePID: liveBridgePID,
		HostPID:   hostPID,
		Address:   mockAddr,
		Token:     expectedToken,
	})
	require.NoError(t, err)

	lookupEnv := func(key string) (string, bool) {
		if key == localstate.AntigravityHookDirEnvironmentVariable {
			return registryDir, true
		}
		return "", false
	}

	runHook := func(stdin string, resolvedHostPID int) (int, string) {
		var stdout, stderr bytes.Buffer
		exitCode := runAntigravityPreInvocationHook(
			context.Background(),
			nil,
			strings.NewReader(stdin),
			&stdout,
			&stderr,
			lookupEnv,
			func() int { return resolvedHostPID },
		)
		return exitCode, strings.TrimSpace(stdout.String())
	}

	// 1. Valid main-agent PreInvocation returns injectSteps with systemMessage, even if HTTP_PROXY is poisoned.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	exitCode, out := runHook(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1","invocationNum":1}`, hostPID)
	assert.Equal(t, 0, exitCode)
	var parsed antigravityPreInvocationResponse
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	require.Len(t, parsed.InjectSteps, 1)
	require.NotNil(t, parsed.InjectSteps[0].SystemMessage)
	assert.Equal(t, `[Orchestra] Unread mail: 1. Use read_mail({"unreadOnly":true}).`, parsed.InjectSteps[0].SystemMessage.SystemMessage)
	assert.Empty(t, parsed.TerminationBehavior)

	// 2. Empty hint returns {}.
	nextHint.Store("")
	exitCode, out = runHook(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1","invocationNum":2}`, hostPID)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", out)

	// 3. Subagent, missing IDs, wrong event, invalid/empty JSON, and missing bridge emit {} without hitting server.
	nextHint.Store("[Orchestra] Unread mail: 1.")
	hitsBefore := serverHits.Load()
	failClosedCases := []struct {
		name  string
		stdin string
		host  int
	}{
		{"subagent", `{"hookEventName":"PreInvocation","conversationId":"sub-1","rootConversationId":"root-1","invocationNum":0}`, hostPID},
		{"missing conversationId", `{"hookEventName":"PreInvocation","rootConversationId":"root-1"}`, hostPID},
		{"missing rootConversationId", `{"hookEventName":"PreInvocation","conversationId":"root-1"}`, hostPID},
		{"wrong event", `{"hookEventName":"PostToolUse","conversationId":"c-1","rootConversationId":"c-1"}`, hostPID},
		{"invalid json", `{broken`, hostPID},
		{"empty stdin", ``, hostPID},
		{"missing bridge for host", `{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`, hostPID + 99},
		{"zero host pid", `{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`, 0},
	}
	for _, tc := range failClosedCases {
		t.Run(tc.name, func(t *testing.T) {
			code, output := runHook(tc.stdin, tc.host)
			assert.Equal(t, 0, code)
			assert.Equal(t, "{}", output)
		})
	}
	assert.Equal(t, hitsBefore, serverHits.Load(), "fail-closed local checks must not dial the bridge")

	// 4. Spoofed response PID or HTTP error fails closed to {}.
	spoofPID.Store(true)
	exitCode, out = runHook(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`, hostPID)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", out)
	spoofPID.Store(false)

	failStatus.Store(http.StatusInternalServerError)
	exitCode, out = runHook(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`, hostPID)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", out)
	failStatus.Store(0)

	// 5. Ambiguous match (>1 live bridge for the same hostPID) fails closed without dialing either bridge.
	secondBridgePID := os.Getppid()
	if secondBridgePID <= 1 || secondBridgePID == liveBridgePID {
		secondBridgePID = 1
	}
	_, err = localstate.WriteAntigravityBridgeRecord(registryDir, localstate.AntigravityBridgeRecord{
		BridgePID: secondBridgePID,
		HostPID:   hostPID,
		Address:   mockAddr,
		Token:     expectedToken,
	})
	require.NoError(t, err)
	hitsBeforeAmbiguous := serverHits.Load()
	exitCode, out = runHook(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`, hostPID)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", out)
	assert.Equal(t, hitsBeforeAmbiguous, serverHits.Load(), "ambiguous host match must not dial any bridge")
}

func TestRunAntigravityPreInvocationHook_SlowBridgeDoesNotBlock(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	liveBridgePID := os.Getpid()
	hostPID := 55222

	blockCh := make(chan struct{})
	slowServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		select {
		case <-blockCh:
		case <-request.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(blockCh)
		slowServer.Close()
	})

	_, err := localstate.WriteAntigravityBridgeRecord(registryDir, localstate.AntigravityBridgeRecord{
		BridgePID: liveBridgePID,
		HostPID:   hostPID,
		Address:   strings.TrimPrefix(slowServer.URL, "http://"),
		Token:     "tok",
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	var stdout, stderr bytes.Buffer
	exitCode := runAntigravityPreInvocationHook(
		ctx,
		[]string{"--hook-dir", registryDir},
		strings.NewReader(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`),
		&stdout,
		&stderr,
		func(string) (string, bool) { return "", false },
		func() int { return hostPID },
	)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", strings.TrimSpace(stdout.String()))
}

func TestRunAntigravityPreInvocationHook_RejectsNonLoopbackAndRedirects(t *testing.T) {
	assert.True(t, isValidLoopbackAddress("127.0.0.1:43210"))
	assert.True(t, isValidLoopbackAddress("[::1]:43210"))
	for _, invalid := range []string{
		"",
		"example.com:8080",
		"localhost:8080",
		"192.168.1.5:8080",
		"10.0.0.1:8080",
		"127.0.0.1:0",
		"127.0.0.1:70000",
		"127.0.0.1",
	} {
		assert.False(t, isValidLoopbackAddress(invalid), "expected %q to be rejected", invalid)
	}

	// Verify HTTP 302 redirects are refused without forwarding bearer tokens.
	var targetHits atomic.Int32
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		writer.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(redirectTarget.Close)

	redirectingBridge := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, redirectTarget.URL, http.StatusFound)
	}))
	t.Cleanup(redirectingBridge.Close)

	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	liveBridgePID := os.Getpid()
	hostPID := 55333
	_, err := localstate.WriteAntigravityBridgeRecord(registryDir, localstate.AntigravityBridgeRecord{
		BridgePID: liveBridgePID,
		HostPID:   hostPID,
		Address:   strings.TrimPrefix(redirectingBridge.URL, "http://"),
		Token:     "secret-tok",
	})
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	exitCode := runAntigravityPreInvocationHook(
		context.Background(),
		[]string{"--hook-dir", registryDir},
		strings.NewReader(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`),
		&stdout,
		&stderr,
		func(string) (string, bool) { return "", false },
		func() int { return hostPID },
	)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", strings.TrimSpace(stdout.String()))
	assert.Equal(t, int32(0), targetHits.Load(), "redirect target must never be called")

	// Verify non-loopback record address fails closed without dialing.
	nonLoopbackDir := filepath.Join(t.TempDir(), "non-loopback")
	_, err = localstate.WriteAntigravityBridgeRecord(nonLoopbackDir, localstate.AntigravityBridgeRecord{
		BridgePID: liveBridgePID,
		HostPID:   hostPID,
		Address:   "192.0.2.1:8080",
		Token:     "secret-tok",
	})
	require.NoError(t, err)
	stdout.Reset()
	exitCode = runAntigravityPreInvocationHook(
		context.Background(),
		[]string{"--hook-dir", nonLoopbackDir},
		strings.NewReader(`{"hookEventName":"PreInvocation","conversationId":"c-1","rootConversationId":"c-1"}`),
		&stdout,
		&stderr,
		func(string) (string, bool) { return "", false },
		func() int { return hostPID },
	)
	assert.Equal(t, 0, exitCode)
	assert.Equal(t, "{}", strings.TrimSpace(stdout.String()))
}
