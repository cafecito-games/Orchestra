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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
)

func TestBridgeStatusLine(t *testing.T) {
	t.Parallel()
	const hostPID = 55222
	testCases := []struct {
		name     string
		input    string
		hostPID  int
		spoofed  bool
		slow     bool
		expected string
	}{
		{name: "shows the bridge text", input: `{"conversation_id":"one"}`, hostPID: hostPID, expected: "♪ one"},
		{name: "before the first conversation", input: `{}`, hostPID: hostPID, expected: "♪ "},
		{name: "malformed input", input: `{`, hostPID: hostPID, expected: "♪ "},
		{name: "no bridge for host", input: `{}`, hostPID: 1},
		{name: "unknown host", input: `{}`},
		{name: "reply from another bridge", input: `{}`, hostPID: hostPID, spoofed: true},
		{name: "slow bridge", input: `{}`, hostPID: hostPID, slow: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			finished := make(chan struct{})
			bridge := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if testCase.slow {
					<-finished
					return
				}
				assert.Equal(t, mcpbridge.StatusEndpointPath, request.URL.Path)
				assert.Equal(t, "Bearer secret", request.Header.Get("Authorization"))
				var statusRequest mcpbridge.StatusRequest
				assert.NoError(t, json.NewDecoder(request.Body).Decode(&statusRequest))
				response := mcpbridge.StatusResponse{BridgePID: os.Getpid(), HostPID: statusRequest.HostPID, Text: "♪ " + statusRequest.ConversationID}
				if testCase.spoofed {
					response.BridgePID++
				}
				_ = json.NewEncoder(writer).Encode(response)
			}))
			defer bridge.Close()
			defer close(finished)
			registryDirectory := filepath.Join(t.TempDir(), "bridges")
			_, err := localstate.WriteAntigravityBridgeRecord(registryDirectory, localstate.AntigravityBridgeRecord{
				BridgePID: os.Getpid(), HostPID: hostPID, Address: strings.TrimPrefix(bridge.URL, "http://"), Token: "secret",
			})
			require.NoError(t, err)
			startedAt := time.Now()
			text := bridgeStatusLine(context.Background(), registryDirectory, testCase.hostPID, antigravityConversationID(strings.NewReader(testCase.input)))
			assert.Equal(t, testCase.expected, text)
			assert.Less(t, time.Since(startedAt), 4*time.Second)
		})
	}
}

func TestRunMCPStatusLine_ExitCodes(t *testing.T) {
	noEnvironment := func(string) (string, bool) { return "", false }
	testCases := []struct {
		name      string
		arguments []string
		expected  int
	}{
		{name: "unavailable bridge still succeeds", arguments: []string{"antigravity"}},
		{name: "claude without a bridge", arguments: []string{"claude"}},
		{name: "usage", arguments: nil},
		{name: "unknown harness", arguments: []string{"codex"}, expected: 2},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var standardOutput, standardError bytes.Buffer
			code := runMCPStatusLine(context.Background(), testCase.arguments, strings.NewReader(`{}`), &standardOutput, &standardError, noEnvironment)
			assert.Equal(t, testCase.expected, code)
		})
	}
}
