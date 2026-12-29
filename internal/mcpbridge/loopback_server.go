package mcpbridge

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

const loopbackRequestMaxBytes = 64 * 1024

// loopbackServer is an authenticated HTTP server on 127.0.0.1 that commands
// started by the harness use to reach the bridge of the same host process. A
// private registry record tells them its address and token.
type loopbackServer struct {
	mutex        sync.Mutex
	started      bool
	closed       bool
	listener     net.Listener
	httpServer   *http.Server
	registryDir  string
	registration localstate.BridgeRecord
}

func (server *loopbackServer) record() (localstate.BridgeRecord, bool) {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	if !server.started || server.closed {
		return localstate.BridgeRecord{}, false
	}
	return server.registration, true
}

func (server *loopbackServer) reset() {
	server.mutex.Lock()
	server.closed = false
	server.mutex.Unlock()
}

// start does nothing when the server already runs or has no registry or host.
func (server *loopbackServer) start(registryDir string, bridgePID int, hostPID int, addRoutes func(mux *http.ServeMux, token string)) {
	if registryDir == "" || hostPID <= 0 {
		return
	}
	server.mutex.Lock()
	if server.started || server.closed {
		server.mutex.Unlock()
		return
	}
	server.started = true
	server.mutex.Unlock()

	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err != nil {
		server.revertStart()
		return
	}
	token := hex.EncodeToString(tokenBytes)

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		server.revertStart()
		return
	}
	mux := http.NewServeMux()
	addRoutes(mux, token)
	httpServer := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 1 * time.Second,
		ReadTimeout:       2 * time.Second,
		IdleTimeout:       5 * time.Second,
	}
	registration := localstate.BridgeRecord{
		BridgePID: bridgePID,
		HostPID:   hostPID,
		Address:   listener.Addr().String(),
		Token:     token,
	}

	server.mutex.Lock()
	if server.closed {
		server.mutex.Unlock()
		_ = listener.Close()
		return
	}
	server.listener = listener
	server.httpServer = httpServer
	server.registryDir = registryDir
	server.registration = registration
	server.mutex.Unlock()

	go func() { _ = httpServer.Serve(listener) }()

	if _, writeErr := localstate.WriteBridgeRecord(registryDir, registration); writeErr != nil {
		server.stop()
		return
	}

	// Guard against stop racing with the record write.
	server.mutex.Lock()
	closedDuringWrite := server.closed
	server.mutex.Unlock()
	if closedDuringWrite {
		_ = localstate.RemoveBridgeRecord(registryDir, bridgePID)
	}
}

func (server *loopbackServer) revertStart() {
	server.mutex.Lock()
	server.started = false
	server.mutex.Unlock()
}

func (server *loopbackServer) stop() {
	server.mutex.Lock()
	server.closed = true
	server.started = false
	httpServer := server.httpServer
	listener := server.listener
	registryDir := server.registryDir
	bridgePID := server.registration.BridgePID
	server.httpServer = nil
	server.listener = nil
	server.registration = localstate.BridgeRecord{BridgePID: bridgePID}
	server.mutex.Unlock()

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
		_ = localstate.RemoveBridgeRecord(registryDir, bridgePID)
	}
}

func (bridge *Bridge) bridgePID() int {
	if bridge.configuration.BridgePID > 0 {
		return bridge.configuration.BridgePID
	}
	return os.Getpid()
}

func (bridge *Bridge) hostPID() int {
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

// authorizeLoopbackRequest writes the rejection itself when it returns false.
func authorizeLoopbackRequest(writer http.ResponseWriter, request *http.Request, expectedToken string) bool {
	if request.Method != http.MethodPost {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return false
	}
	expectedHeader := "Bearer " + expectedToken
	actualHeader := request.Header.Get("Authorization")
	if subtle.ConstantTimeCompare([]byte(actualHeader), []byte(expectedHeader)) != 1 {
		writer.WriteHeader(http.StatusUnauthorized)
		return false
	}
	return true
}
