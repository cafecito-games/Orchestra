package mcpbridge

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const (
	AntigravityHookEndpointPath        = "/checkpoint"
	antigravityHookEventPreInvocation  = "PreInvocation"
	antigravityMetaRootConversationKey = "antigravity.google/root_conversation_id"
	antigravityHookRequestMaxBytes     = 64 * 1024
	antigravityClearIdentifyTimeout    = 2 * time.Second
)

// AntigravityHookRequest is sent by `orchestra mcp hook antigravity` over the
// bridge's authenticated loopback HTTP endpoint.
type AntigravityHookRequest struct {
	HostPID            int    `json:"hostPid"`
	ConversationID     string `json:"conversationId"`
	RootConversationID string `json:"rootConversationId"`
	Event              string `json:"event"`
	InvocationNum      int    `json:"invocationNum"`
}

// AntigravityHookResponse is returned by the bridge's local checkpoint endpoint.
type AntigravityHookResponse struct {
	BridgePID int    `json:"bridgePid"`
	HostPID   int    `json:"hostPid"`
	Hint      string `json:"hint,omitempty"`
}

type antigravityHookState struct {
	mutex       sync.Mutex
	started     bool
	closed      bool
	listener    net.Listener
	httpServer  *http.Server
	token       string
	registryDir string
	bridgePID   int
	hostPID     int
	address     string
}

func (bridge *Bridge) antigravityRegistryDir() string {
	if trimmed := strings.TrimSpace(bridge.configuration.AntigravityHookDir); trimmed != "" {
		if localstate.IsDisabledConnectionFilePath(trimmed) {
			return ""
		}
		return trimmed
	}
	return localstate.AntigravityBridgeRegistryDirForConnectionFile(bridge.configuration.ConnectionFilePath)
}

func (bridge *Bridge) antigravityBridgePID() int {
	if bridge.configuration.AntigravityBridgePID > 0 {
		return bridge.configuration.AntigravityBridgePID
	}
	return os.Getpid()
}

func (bridge *Bridge) antigravityHostPID() int {
	bridge.mailMutex.RLock()
	hostPID := bridge.mailRegistration.ProcessID
	bridge.mailMutex.RUnlock()
	return hostPID
}

func (bridge *Bridge) currentHostParentPID() int {
	if bridge.parentPIDFunc != nil {
		return bridge.parentPIDFunc()
	}
	// When ProcessID was injected explicitly (for example in unit tests), keep
	// matching that injected host PID unless a custom parentPIDFunc is supplied.
	if bridge.configuration.ProcessID > 0 {
		return bridge.configuration.ProcessID
	}
	return os.Getppid()
}

// AntigravityHookRecord returns the active local hook IPC registration record,
// if the Antigravity checkpoint endpoint has been started.
func (bridge *Bridge) AntigravityHookRecord() (localstate.AntigravityBridgeRecord, bool) {
	bridge.antigravityHook.mutex.Lock()
	defer bridge.antigravityHook.mutex.Unlock()
	if !bridge.antigravityHook.started || bridge.antigravityHook.closed {
		return localstate.AntigravityBridgeRecord{}, false
	}
	return localstate.AntigravityBridgeRecord{
		BridgePID: bridge.antigravityHook.bridgePID,
		HostPID:   bridge.antigravityHook.hostPID,
		Address:   bridge.antigravityHook.address,
		Token:     bridge.antigravityHook.token,
	}, true
}

func (bridge *Bridge) resetAntigravityHookState() {
	bridge.antigravityHook.mutex.Lock()
	bridge.antigravityHook.closed = false
	bridge.antigravityHook.mutex.Unlock()
}

func (bridge *Bridge) ensureAntigravityCheckpointServer() {
	registryDir := bridge.antigravityRegistryDir()
	hostPID := bridge.antigravityHostPID()
	if registryDir == "" || hostPID <= 0 {
		return
	}

	bridge.antigravityHook.mutex.Lock()
	if bridge.antigravityHook.started || bridge.antigravityHook.closed {
		bridge.antigravityHook.mutex.Unlock()
		return
	}
	bridge.antigravityHook.started = true
	bridge.antigravityHook.mutex.Unlock()

	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err != nil {
		bridge.revertAntigravityStartFailed()
		return
	}
	token := hex.EncodeToString(tokenBytes)

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		bridge.revertAntigravityStartFailed()
		return
	}

	bridgePID := bridge.antigravityBridgePID()
	address := listener.Addr().String()
	mux := http.NewServeMux()
	mux.HandleFunc(AntigravityHookEndpointPath, func(writer http.ResponseWriter, request *http.Request) {
		bridge.handleAntigravityHookHTTP(writer, request, token, bridgePID, hostPID)
	})
	httpServer := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 1 * time.Second,
		ReadTimeout:       2 * time.Second,
		IdleTimeout:       5 * time.Second,
	}

	bridge.antigravityHook.mutex.Lock()
	if bridge.antigravityHook.closed {
		bridge.antigravityHook.mutex.Unlock()
		_ = listener.Close()
		return
	}
	bridge.antigravityHook.listener = listener
	bridge.antigravityHook.httpServer = httpServer
	bridge.antigravityHook.token = token
	bridge.antigravityHook.registryDir = registryDir
	bridge.antigravityHook.bridgePID = bridgePID
	bridge.antigravityHook.hostPID = hostPID
	bridge.antigravityHook.address = address
	bridge.antigravityHook.mutex.Unlock()

	go func() {
		if serveErr := httpServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return
		}
	}()

	record := localstate.AntigravityBridgeRecord{
		BridgePID: bridgePID,
		HostPID:   hostPID,
		Address:   address,
		Token:     token,
	}
	if _, writeErr := localstate.WriteAntigravityBridgeRecord(registryDir, record); writeErr != nil {
		bridge.stopAntigravityCheckpointServer()
		return
	}

	// Guard against stopAntigravityCheckpointServer racing with the record write.
	bridge.antigravityHook.mutex.Lock()
	closedDuringWrite := bridge.antigravityHook.closed
	bridge.antigravityHook.mutex.Unlock()
	if closedDuringWrite {
		_ = localstate.RemoveAntigravityBridgeRecord(registryDir, bridgePID)
	}
}

func (bridge *Bridge) revertAntigravityStartFailed() {
	bridge.antigravityHook.mutex.Lock()
	bridge.antigravityHook.started = false
	bridge.antigravityHook.mutex.Unlock()
}

func (bridge *Bridge) stopAntigravityCheckpointServer() {
	bridge.antigravityHook.mutex.Lock()
	bridge.antigravityHook.closed = true
	httpServer := bridge.antigravityHook.httpServer
	listener := bridge.antigravityHook.listener
	registryDir := bridge.antigravityHook.registryDir
	bridgePID := bridge.antigravityHook.bridgePID
	bridge.antigravityHook.started = false
	bridge.antigravityHook.httpServer = nil
	bridge.antigravityHook.listener = nil
	bridge.antigravityHook.token = ""
	bridge.antigravityHook.address = ""
	bridge.antigravityHook.mutex.Unlock()

	if httpServer != nil {
		shutdownContext, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		if shutdownErr := httpServer.Shutdown(shutdownContext); shutdownErr != nil {
			_ = httpServer.Close()
		}
		cancel()
	} else if listener != nil {
		_ = listener.Close()
	}
	if registryDir != "" && bridgePID > 0 {
		_ = localstate.RemoveAntigravityBridgeRecord(registryDir, bridgePID)
	}
}

func (bridge *Bridge) noteAntigravityToolMeta(meta mcp.Meta) {
	if len(meta) == 0 {
		return
	}
	rawRoot, ok := meta[antigravityMetaRootConversationKey].(string)
	if !ok {
		return
	}
	rootID := strings.TrimSpace(rawRoot)
	if rootID == "" {
		return
	}
	bridge.observeAntigravityRootConversation(rootID)
}

// observeAntigravityRootConversation latches the bridge to a single Antigravity
// root conversation ID. If a second distinct root conversation ID ever appears
// (for example in a shared `agy server`, Agent View /new, or Antigravity App),
// the bridge permanently marks itself ambiguous, clears checkpointHook on the
// hub, and fails closed for all future hook calls.
func (bridge *Bridge) observeAntigravityRootConversation(rootConversationID string) bool {
	trimmedRoot := strings.TrimSpace(rootConversationID)
	if trimmedRoot == "" {
		return true
	}
	var clearRegistration *protocol.ClientMailRegistration

	bridge.mailMutex.Lock()
	if bridge.antigravityMultiRoot {
		bridge.mailMutex.Unlock()
		return true
	}
	if bridge.antigravityRootConversationID == "" {
		bridge.antigravityRootConversationID = trimmedRoot
		bridge.mailMutex.Unlock()
		return false
	}
	if bridge.antigravityRootConversationID == trimmedRoot {
		bridge.mailMutex.Unlock()
		return false
	}
	bridge.antigravityMultiRoot = true
	bridge.mailRegistration.CheckpointHook = false
	if bridge.antigravityRetractAttempts < 2 {
		bridge.antigravityRetractAttempts++
		copyReg := bridge.mailRegistration
		clearRegistration = &copyReg
	}
	bridge.mailMutex.Unlock()

	if clearRegistration != nil && bridge.isConnected() {
		go bridge.clearAntigravityCheckpointHookOnHub(*clearRegistration)
	}
	return true
}

func (bridge *Bridge) clearAntigravityCheckpointHookOnHub(registration protocol.ClientMailRegistration) {
	registration.CheckpointHook = false
	clearContext, cancel := context.WithTimeout(context.Background(), antigravityClearIdentifyTimeout)
	defer cancel()
	_ = bridge.identifyMailboxWithRegistration(clearContext, registration)
}

func (bridge *Bridge) handleAntigravityHookHTTP(
	writer http.ResponseWriter,
	request *http.Request,
	expectedToken string,
	bridgePID int,
	hostPID int,
) {
	if request.Method != http.MethodPost {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	expectedHeader := "Bearer " + expectedToken
	actualHeader := request.Header.Get("Authorization")
	if subtle.ConstantTimeCompare([]byte(actualHeader), []byte(expectedHeader)) != 1 {
		writer.WriteHeader(http.StatusUnauthorized)
		return
	}

	writeResponse := func(hint string) {
		encoded, err := json.Marshal(AntigravityHookResponse{
			BridgePID: bridgePID,
			HostPID:   hostPID,
			Hint:      hint,
		})
		if err != nil {
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write(encoded)
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(request.Body, antigravityHookRequestMaxBytes+1))
	if readErr != nil || len(bodyBytes) > antigravityHookRequestMaxBytes {
		writeResponse("")
		return
	}
	var hookRequest AntigravityHookRequest
	if json.Unmarshal(bodyBytes, &hookRequest) != nil {
		writeResponse("")
		return
	}
	if hookRequest.Event != antigravityHookEventPreInvocation {
		writeResponse("")
		return
	}
	if hookRequest.HostPID <= 0 || hookRequest.HostPID != hostPID || bridge.currentHostParentPID() != hostPID {
		writeResponse("")
		return
	}
	conversationID := strings.TrimSpace(hookRequest.ConversationID)
	rootConversationID := strings.TrimSpace(hookRequest.RootConversationID)
	if conversationID == "" || rootConversationID == "" || conversationID != rootConversationID {
		// Subagents (conversationId != rootConversationId) and incomplete
		// payloads fail closed and leave pending state untouched for the main agent.
		writeResponse("")
		return
	}
	if bridge.observeAntigravityRootConversation(rootConversationID) {
		writeResponse("")
		return
	}

	hint, ok := bridge.evaluateCheckpointHook(
		request.Context(),
		func() bool { return !bridge.antigravityMultiRoot },
		func(reg protocol.ClientMailRegistration) { go bridge.clearAntigravityCheckpointHookOnHub(reg) },
		func(text string) (string, bool) { return text, true },
	)
	if !ok {
		writeResponse("")
		return
	}
	writeResponse(hint)
}
