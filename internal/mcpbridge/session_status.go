package mcpbridge

import (
	"context"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const (
	SessionStatusToolName = "session_status"

	sessionStatusFreshness      = 10 * time.Second
	sessionStatusReadWait       = 400 * time.Millisecond
	sessionStatusRequestTimeout = 5 * time.Second
	sessionStatusStartupGrace   = 10 * time.Second
)

// sessionStatusCache holds the last status the hub reported. Harnesses may read
// it every second, so reads refresh it only once it is stale or invalidated.
type sessionStatusCache struct {
	mutex         sync.Mutex
	startedAt     time.Time
	supported     bool
	everConnected bool
	status        *protocol.SessionStatus
	generation    uint64
	// identityGeneration changes when the bridge learns a new identity, so a
	// status requested before then cannot bring the old name back.
	identityGeneration uint64
	// attemptedAt and attemptedGeneration describe the last refresh whether or
	// not it succeeded, so a failing hub is not asked again on every read.
	attemptedAt         time.Time
	attemptedGeneration uint64
	refreshing          chan struct{}
}

func (cache *sessionStatusCache) invalidate() {
	cache.mutex.Lock()
	cache.generation++
	cache.mutex.Unlock()
}

func (cache *sessionStatusCache) discardIdentity() {
	cache.mutex.Lock()
	cache.generation++
	cache.identityGeneration++
	cache.status = nil
	cache.mutex.Unlock()
}

func (cache *sessionStatusCache) recordWelcome(supported bool) {
	cache.mutex.Lock()
	cache.supported = supported
	cache.everConnected = true
	cache.generation++
	if !supported {
		cache.status = nil
	}
	cache.mutex.Unlock()
}

// refresh returns a channel that closes when the current refresh ends, starting
// one if the cache is stale. It returns nil when no refresh is needed.
func (cache *sessionStatusCache) refresh(fetch func() (*protocol.SessionStatus, bool)) <-chan struct{} {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	if cache.refreshing != nil {
		return cache.refreshing
	}
	isFresh := cache.attemptedGeneration == cache.generation && time.Since(cache.attemptedAt) < sessionStatusFreshness
	if !cache.supported || isFresh {
		return nil
	}
	done := make(chan struct{})
	cache.refreshing = done
	generation := cache.generation
	identityGeneration := cache.identityGeneration
	go func() {
		status, ok := fetch()
		cache.mutex.Lock()
		if ok && identityGeneration == cache.identityGeneration {
			cache.status = status
		}
		cache.attemptedAt = time.Now()
		cache.attemptedGeneration = generation
		cache.refreshing = nil
		cache.mutex.Unlock()
		close(done)
	}()
	return done
}

// sessionStatusSnapshot must stay free of side effects on the agent: it never
// opens the hub connection gate, records a hint, or claims a conversation.
func (bridge *Bridge) sessionStatusSnapshot(operationContext context.Context) SessionStatusSnapshot {
	if bridge.configuration.Observer {
		return SessionStatusSnapshot{}
	}
	connection := bridge.currentConnection()
	if connection == nil {
		return bridge.disconnectedStatusSnapshot()
	}
	if refreshed := bridge.statusCache.refresh(func() (*protocol.SessionStatus, bool) {
		return bridge.fetchSessionStatus(connection)
	}); refreshed != nil {
		wait := time.NewTimer(sessionStatusReadWait)
		defer wait.Stop()
		select {
		case <-refreshed:
		case <-wait.C:
		case <-operationContext.Done():
		}
		// A lost connection also ends the refresh, leaving outdated counts.
		if bridge.currentConnection() == nil {
			return bridge.disconnectedStatusSnapshot()
		}
	}

	snapshot := SessionStatusSnapshot{State: StatusStateOnline}
	mailbox := bridge.Mailbox()
	if mailbox == nil {
		return snapshot
	}
	snapshot.Handle = mailbox.Handle
	bridge.statusCache.mutex.Lock()
	status := bridge.statusCache.status
	bridge.statusCache.mutex.Unlock()
	if status == nil || status.MailboxID != mailbox.ID {
		return snapshot
	}
	unreadMail := status.UnreadMailCount
	snapshot.Handle = status.Handle
	snapshot.UnreadMail = &unreadMail
	snapshot.LobbyMention = status.LobbyUnreadMentionCount
	snapshot.LobbyUnread = status.LobbyUnreadCount
	return snapshot
}

func (bridge *Bridge) currentConnection() *websocket.Conn {
	bridge.connectionMutex.Lock()
	defer bridge.connectionMutex.Unlock()
	return bridge.connection
}

func (bridge *Bridge) disconnectedStatusSnapshot() SessionStatusSnapshot {
	bridge.connectGateMutex.Lock()
	isSubagentBridge := bridge.codexSubagentSeen && !bridge.connectGateClosed
	bridge.connectGateMutex.Unlock()
	if isSubagentBridge {
		// Codex subagent bridges deliberately stay off the hub.
		return SessionStatusSnapshot{}
	}

	bridge.statusCache.mutex.Lock()
	everConnected := bridge.statusCache.everConnected
	startedAt := bridge.statusCache.startedAt
	status := bridge.statusCache.status
	bridge.statusCache.mutex.Unlock()
	isRejected := bridge.registrationRejected.Load()
	if !isRejected && !everConnected && time.Since(startedAt) < sessionStatusStartupGrace {
		return SessionStatusSnapshot{State: StatusStateConnecting}
	}
	snapshot := SessionStatusSnapshot{State: StatusStateOffline}
	if isRejected {
		snapshot.State = StatusStateRejected
	}
	if mailbox := bridge.Mailbox(); mailbox != nil {
		snapshot.Handle = mailbox.Handle
		if status != nil && status.MailboxID == mailbox.ID {
			snapshot.Handle = status.Handle
		}
	}
	return snapshot
}

func (bridge *Bridge) fetchSessionStatus(connection *websocket.Conn) (*protocol.SessionStatus, bool) {
	requestContext, cancel := context.WithTimeout(context.Background(), sessionStatusRequestTimeout)
	defer cancel()
	response, ok := bridge.requestFromHub(requestContext, connection, "session.status")
	return response.SessionStatus, ok
}

func sessionStatusTool() *mcp.Tool {
	return &mcp.Tool{
		Meta: mcp.Meta{
			"ui": map[string]any{"visibility": []string{"app"}},
			"openai/ui": map[string]any{
				"entrypoints": []map[string]any{{"type": "statusline", "resourceUri": codexStatusLineURI}},
			},
		},
		Name:        SessionStatusToolName,
		Title:       "Orchestra",
		Description: "Internal status line source. Returns this session's Orchestra name, connection state, and unread counts for display to the operator.",
		InputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties":           map[string]any{},
		},
	}
}

// addSessionStatus registers the Codex status line provider. It bypasses
// addTool, which would append unread hints and mark them as delivered.
func (bridge *Bridge) addSessionStatus(protocolServer *mcp.Server) {
	protocolServer.AddTool(sessionStatusTool(), func(operationContext context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: bridge.sessionStatusSnapshot(operationContext).Text()}},
		}, nil
	})
	protocolServer.AddResource(&mcp.Resource{
		URI:         codexStatusLineURI,
		Name:        "orchestra-statusline",
		Description: "Codex status line footer with this session's Orchestra status.",
		MIMEType:    codexStatusLineMIMEType,
	}, bridge.readCodexStatusLine)
}
