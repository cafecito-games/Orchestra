// Package mcpbridge implements the `orchestra mcp` stdio Model Context Protocol
// bridge connecting local coding agents to the Orchestra master daemon.
package mcpbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/slave"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

const (
	maximumLineBytes              = 4 * 1024 * 1024
	rpcCallTimeout                = 30 * time.Second
	gitInspectionTimeout          = 5 * time.Second
	codexClientName               = "codex-mcp-client"
	defaultCodexConnectDelay      = 2 * time.Second
	defaultInboxCheckpointTimeout = 1 * time.Second
)

type Configuration struct {
	ConfigFilePath           string
	SubscriptionHome         string
	Profile                  string
	Endpoint                 string
	Token                    string
	ClientID                 string
	MailName                 string
	MailHost                 string
	Observer                 bool
	Workspace                string
	ProcessID                int
	BridgePID                int
	AntigravityHookDir       string
	ClaudeBridgeDir          string
	HTTPClient               *http.Client
	ConnectionFilePath       string
	TaskClaimsDirectory      string
	LegacyConnectionFilePath string
	EndpointExplicit         bool
	TokenExplicit            bool
	TLSExplicit              bool
	ClientIDProvisional      bool
}

func ParseConfiguration(arguments []string, rawLookupEnvironment func(string) (string, bool)) (Configuration, error) {
	defaultConnectionFile := localstate.ResolveConnectionFilePath(rawLookupEnvironment)
	lookupEnvironment := rawLookupEnvironment
	if lookupEnvironment == nil {
		lookupEnvironment = os.LookupEnv
	}

	environmentEndpoint := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_ENDPOINT", "CONTROL_ENDPOINT")
	environmentToken := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_TOKEN")
	environmentTLSCACert := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_TLS_CA")
	environmentTLSInsecureRaw := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_TLS_INSECURE")

	defaultEndpoint := environmentEndpoint
	if defaultEndpoint == "" {
		defaultEndpoint = slave.DefaultEndpoint
	}
	defaultToken := environmentToken

	environmentClientID := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_CLIENT_ID")
	defaultClientID := environmentClientID
	if defaultClientID == "" {
		defaultClientID = protocol.NewIdentifier("mcp-client")
	}
	defaultMailName := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_MAIL_NAME", "ORCHESTRA_AGENT_NAME")
	defaultMailHost := firstEnvironmentValue(lookupEnvironment, "ORCHESTRA_MAIL_HOST")
	environmentObserverRaw := firstEnvironmentValue(lookupEnvironment, ObserverEnvironmentVariable)
	defaultObserver, environmentObserverErr := ParseObserverValue(environmentObserverRaw)

	defaultTLSCACert := environmentTLSCACert
	defaultTLSInsecure := environmentTLSInsecureRaw == "1" || strings.EqualFold(environmentTLSInsecureRaw, "true")

	flagSet := flag.NewFlagSet("orchestra mcp", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)

	antigravityHookDir := localstate.ResolveAntigravityBridgeRegistryDir(rawLookupEnvironment)
	if explicitHookDir, hasExplicit := lookupEnvironment(localstate.AntigravityHookDirEnvironmentVariable); hasExplicit && localstate.IsDisabledConnectionFilePath(explicitHookDir) {
		antigravityHookDir = "none"
	}
	configuration := Configuration{
		SubscriptionHome:   localstate.HomeDirectory(rawLookupEnvironment),
		AntigravityHookDir: antigravityHookDir,
		ClaudeBridgeDir:    localstate.ResolveClaudeBridgeRegistryDir(rawLookupEnvironment),
	}
	var configFileFlag string
	var profileFlag string
	var tlsCACert string
	var tlsInsecure bool
	flagSet.StringVar(&configFileFlag, "config", "", "Path to Orchestra TOML config file (default ~/.orchestra/config.toml)")
	flagSet.StringVar(&profileFlag, "profile", "", "Configuration profile name in config.toml (default \"default\")")
	flagSet.StringVar(&configuration.Endpoint, "endpoint", defaultEndpoint, "Orchestra master HTTP or WebSocket endpoint")
	flagSet.StringVar(&configuration.Endpoint, "control-endpoint", defaultEndpoint, "Orchestra master HTTP or WebSocket endpoint")
	flagSet.StringVar(&configuration.Token, "token", defaultToken, "Bearer token matching ORCHESTRA_TOKEN")
	flagSet.StringVar(&configuration.ConnectionFilePath, "connection-file", defaultConnectionFile, "Local connection state file path")
	flagSet.StringVar(&configuration.ClientID, "client-id", defaultClientID, "Stable orchestrator client identifier")
	flagSet.StringVar(&configuration.MailName, "name", defaultMailName, "Optional agent mail handle (for example \"auth-api\")")
	flagSet.StringVar(&configuration.MailHost, "host", defaultMailHost, "Optional agent mail host override (defaults to local hostname)")
	flagSet.BoolVar(&configuration.Observer, "observer", defaultObserver, "Connect in read-only observer mode without registering a mailbox or lobby presence")
	flagSet.StringVar(&tlsCACert, "tls-ca", defaultTLSCACert, "Optional CA certificate PEM path for wss:// / https://")
	flagSet.BoolVar(&tlsInsecure, "tls-insecure", defaultTLSInsecure, "Skip TLS certificate verification")

	if err := flagSet.Parse(arguments); err != nil {
		return Configuration{}, err
	}
	if flagSet.NArg() > 0 {
		return Configuration{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flagSet.Args(), " "))
	}

	cliFlags := map[string]bool{}
	flagSet.Visit(func(visited *flag.Flag) {
		cliFlags[visited.Name] = true
	})
	if !cliFlags["observer"] && environmentObserverErr != nil {
		return Configuration{}, environmentObserverErr
	}

	appliedProfile, profileErr := localstate.ApplyProfileToFlagSet(flagSet, localstate.ProfileOptions{
		Subcommand:        localstate.SubcommandMCP,
		ConfigFlag:        configFileFlag,
		ConfigFlagSet:     cliFlags["config"],
		ProfileFlag:       profileFlag,
		ProfileFlagSet:    cliFlags["profile"],
		LookupEnvironment: rawLookupEnvironment,
	})
	if profileErr != nil {
		return Configuration{}, profileErr
	}
	configuration.ConfigFilePath = appliedProfile.ConfigFilePath
	configuration.Profile = appliedProfile.Profile

	configuration.EndpointExplicit = environmentEndpoint != ""
	configuration.TokenExplicit = environmentToken != ""
	configuration.TLSExplicit = environmentTLSCACert != "" || environmentTLSInsecureRaw != ""
	clientIDExplicit := environmentClientID != ""
	connectionFileExplicit := false
	flagSet.Visit(func(visited *flag.Flag) {
		switch visited.Name {
		case "endpoint", "control-endpoint":
			configuration.EndpointExplicit = true
		case "token":
			configuration.TokenExplicit = true
		case "tls-ca", "tls-insecure":
			configuration.TLSExplicit = true
		case "connection-file":
			connectionFileExplicit = true
		case "client-id":
			clientIDExplicit = true
		}
	})
	configuration.ClientIDProvisional = !clientIDExplicit
	if !connectionFileExplicit {
		configuration.LegacyConnectionFilePath = localstate.ResolveLegacyHomeConnectionFilePath(rawLookupEnvironment)
	}
	configuration.TaskClaimsDirectory = localstate.TaskClaimRecordsDirForConnectionFile(configuration.ConnectionFilePath)

	if configuration.ConnectionFilePath != "" && (!configuration.EndpointExplicit || !configuration.TokenExplicit || !configuration.TLSExplicit) {
		var discoveredState localstate.ConnectionState
		var hasDiscoveredState bool
		var readErr error
		if configuration.EndpointExplicit {
			discoveredState, _, hasDiscoveredState, readErr = localstate.FindMatchingConnectionState(
				configuration.ConnectionFilePath,
				configuration.LegacyConnectionFilePath,
				configuration.Endpoint,
			)
		} else {
			discoveredState, _, hasDiscoveredState, readErr = localstate.ResolveActiveConnectionStateWithFallback(
				configuration.ConnectionFilePath,
				configuration.LegacyConnectionFilePath,
			)
		}
		if readErr == nil && hasDiscoveredState {
			if !configuration.EndpointExplicit && discoveredState.Endpoint != "" {
				configuration.Endpoint = discoveredState.Endpoint
			}
			if !configuration.TokenExplicit && (discoveredState.Token != "" || strings.EqualFold(discoveredState.AuthMode, "tailscale")) {
				configuration.Token = discoveredState.Token
			}
			if !configuration.TLSExplicit {
				if discoveredState.TLSCACert != "" {
					tlsCACert = discoveredState.TLSCACert
				}
				if discoveredState.TLSInsecure {
					tlsInsecure = discoveredState.TLSInsecure
				}
			}
		}
	}

	if !protocol.IsIdentifier(configuration.ClientID) {
		return Configuration{}, fmt.Errorf("invalid --client-id %q", configuration.ClientID)
	}
	if strings.TrimSpace(configuration.MailHost) != "" {
		if _, ok := protocol.NormalizeMailHost(configuration.MailHost); !ok {
			return Configuration{}, fmt.Errorf("invalid --host %q", configuration.MailHost)
		}
	}
	if strings.TrimSpace(configuration.MailName) != "" {
		hostForValidation := configuration.MailHost
		if strings.TrimSpace(hostForValidation) == "" {
			hostForValidation = "local"
		}
		if _, _, _, err := protocol.NormalizeRenameTarget(configuration.MailName, hostForValidation); err != nil {
			return Configuration{}, fmt.Errorf("invalid --name %q: %w", configuration.MailName, err)
		}
	}
	if tlsCACert != "" || tlsInsecure {
		httpClient, tlsErr := protocol.BuildHTTPClient(tlsCACert, tlsInsecure, 0)
		if tlsErr != nil {
			if configuration.TLSExplicit {
				return Configuration{}, tlsErr
			}
			httpClient = &http.Client{}
		}
		configuration.HTTPClient = httpClient
	}
	return configuration, nil
}

type Bridge struct {
	contracts     bridgeContracts
	configuration Configuration
	sessionID     string

	mcpConnectionMutex sync.RWMutex
	mcpConnection      mcp.Connection
	toolMutex          sync.Mutex
	protocolServer     *mcp.Server
	toolScopes         []string
	toolScopesKnown    bool

	connectionMutex   sync.Mutex
	connection        *websocket.Conn
	connected         chan struct{}
	sessionSuperseded atomic.Bool
	// registrationRejected holds the outcome of the latest connection attempt.
	// The bridge keeps retrying, because a hub upgrade can lift the rejection.
	registrationRejected atomic.Bool
	identifySlotOnce     sync.Once
	identifySlot         chan struct{}
	activeEndpoint       string
	activeToken          string
	activeHTTPClient     *http.Client

	connectGateMutex  sync.Mutex
	connectGateReady  chan struct{}
	connectGateClosed bool
	codexConnectTimer *time.Timer
	codexSubagentSeen bool
	codexConnectDelay time.Duration

	inboxCheckpointTimeout time.Duration
	beforeCommitCheckpoint func()
	parentPIDFunc          func() int
	antigravityHook        loopbackServer
	claudeStatus           loopbackServer

	requestSequence atomic.Int64
	pendingMutex    sync.Mutex
	pendingCalls    map[string]chan protocol.OrchestratorServerMessage

	attachedMutex   sync.Mutex
	attachedThreads map[string]bool

	taskClaims taskClaimVault

	mailMutex                     sync.RWMutex
	clientID                      string
	clientIDProvisional           bool
	latchedSessionHarness         string
	latchedSessionKey             string
	sessionIdentityAmbiguous      bool
	mailRegistration              protocol.ClientMailRegistration
	mailIdentified                bool
	mailbox                       *protocol.AgentMailbox
	lastHint                      protocol.InboxCheckpoint
	checkpointPendingGeneration   uint64
	checkpointClearedGeneration   uint64
	hubSupportsCheckpoint         bool
	hubSupportsStatusIssueClaim   bool
	hubSupportsObserver           bool
	hubSupportsSessionIdentity    bool
	clientIDIdentifyAttemptedFor  string
	openCodeSession               openCodeSessionState
	antigravityRootConversationID string
	antigravityMultiRoot          bool
	antigravityRetractAttempts    int

	statusCache sessionStatusCache
}

func NewBridge(configuration Configuration) *Bridge {
	if configuration.Endpoint == "" {
		configuration.Endpoint = slave.DefaultEndpoint
	}
	clientIDProvisional := configuration.ClientIDProvisional
	if configuration.ClientID == "" {
		configuration.ClientID = protocol.NewIdentifier("mcp-client")
		clientIDProvisional = true
	}
	host := strings.TrimSpace(configuration.MailHost)
	if host == "" {
		if hostname, err := os.Hostname(); err == nil && strings.TrimSpace(hostname) != "" {
			host = protocol.NormalizeHostnameSlug(hostname)
		} else {
			host = "local"
		}
	} else {
		host = protocol.NormalizeHostnameSlug(host)
	}
	workspaceDirectory := strings.TrimSpace(configuration.Workspace)
	if workspaceDirectory == "" {
		if currentDirectory, err := os.Getwd(); err == nil {
			workspaceDirectory = currentDirectory
		}
	}
	repository, branch := detectGitRepositoryAndBranch(context.Background(), workspaceDirectory)
	processID := configuration.ProcessID
	if processID <= 0 {
		processID = os.Getppid()
	}
	return &Bridge{
		statusCache:            sessionStatusCache{startedAt: time.Now()},
		configuration:          configuration,
		clientID:               configuration.ClientID,
		clientIDProvisional:    clientIDProvisional,
		sessionID:              protocol.NewIdentifier("mcp-session"),
		connected:              make(chan struct{}),
		codexConnectDelay:      defaultCodexConnectDelay,
		inboxCheckpointTimeout: defaultInboxCheckpointTimeout,
		pendingCalls:           map[string]chan protocol.OrchestratorServerMessage{},
		attachedThreads:        map[string]bool{},
		taskClaims:             newTaskClaimVault(configuration.TaskClaimsDirectory, workspaceDirectory),
		mailRegistration: protocol.ClientMailRegistration{
			RequestedName: strings.TrimSpace(configuration.MailName),
			Host:          host,
			Workspace:     workspaceDirectory,
			Repository:    repository,
			Branch:        branch,
			Observer:      configuration.Observer,
			ProcessID:     processID,
		},
	}
}

func (bridge *Bridge) Run(operationContext context.Context, input io.Reader, output io.Writer) error {
	bridgeContext, cancelBridge := context.WithCancel(operationContext)
	defer cancelBridge()

	bridge.sessionSuperseded.Store(false)
	bridge.registrationRejected.Store(false)
	connectGateReady := bridge.resetConnectGate()
	defer bridge.stopCodexConnectTimer()
	bridge.antigravityHook.reset()
	defer bridge.antigravityHook.stop()
	bridge.claudeStatus.reset()
	defer bridge.claudeStatus.stop()

	connectionDone := make(chan struct{})
	go func() {
		defer close(connectionDone)
		select {
		case <-bridgeContext.Done():
			return
		case <-connectGateReady:
		}
		bridge.maintainWebSocketLoop(bridgeContext)
	}()

	protocolServer := bridge.newProtocolServer()
	transport := &capturingTransport{
		bridge: bridge,
		delegate: &mcp.IOTransport{
			Reader:        closingReader{Reader: input},
			Writer:        noCloseWriter{Writer: output},
			MaxLineLength: maximumLineBytes,
		},
	}
	runErr := protocolServer.Run(bridgeContext, transport)
	cancelBridge()
	<-connectionDone
	if errors.Is(runErr, io.EOF) || errors.Is(runErr, context.Canceled) {
		return nil
	}
	return runErr
}

func (bridge *Bridge) resetConnectGate() chan struct{} {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	if bridge.codexConnectTimer != nil {
		bridge.codexConnectTimer.Stop()
		bridge.codexConnectTimer = nil
	}
	bridge.connectGateReady = make(chan struct{})
	bridge.connectGateClosed = false
	bridge.codexSubagentSeen = false
	return bridge.connectGateReady
}

func (bridge *Bridge) stopCodexConnectTimer() {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	if bridge.codexConnectTimer != nil {
		bridge.codexConnectTimer.Stop()
		bridge.codexConnectTimer = nil
	}
}

func (bridge *Bridge) releaseHubConnectGate() {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	if bridge.codexConnectTimer != nil {
		bridge.codexConnectTimer.Stop()
		bridge.codexConnectTimer = nil
	}
	if bridge.connectGateReady != nil && !bridge.connectGateClosed {
		close(bridge.connectGateReady)
		bridge.connectGateClosed = true
	}
}

func (bridge *Bridge) scheduleCodexDelayedConnect() {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	if bridge.connectGateReady == nil || bridge.connectGateClosed || bridge.codexSubagentSeen {
		return
	}
	if bridge.codexConnectTimer != nil {
		return
	}
	delay := bridge.codexConnectDelay
	if delay <= 0 {
		delay = defaultCodexConnectDelay
	}
	bridge.codexConnectTimer = time.AfterFunc(delay, func() {
		bridge.connectGateMutex.Lock()
		defer bridge.connectGateMutex.Unlock()
		bridge.codexConnectTimer = nil
		if bridge.codexSubagentSeen {
			return
		}
		if bridge.connectGateReady != nil && !bridge.connectGateClosed {
			close(bridge.connectGateReady)
			bridge.connectGateClosed = true
		}
	})
}

func (bridge *Bridge) noteCodexSubagentCheckpoint() {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	bridge.codexSubagentSeen = true
	if bridge.codexConnectTimer != nil {
		bridge.codexConnectTimer.Stop()
		bridge.codexConnectTimer = nil
	}
}

func (bridge *Bridge) isConnected() bool {
	bridge.connectionMutex.Lock()
	defer bridge.connectionMutex.Unlock()
	return bridge.connection != nil
}

type closingReader struct {
	io.Reader
}

func (reader closingReader) Close() error {
	if closer, ok := reader.Reader.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

type noCloseWriter struct {
	io.Writer
}

func (writer noCloseWriter) Close() error { return nil }

type capturingTransport struct {
	bridge   *Bridge
	delegate mcp.Transport
}

func (transport *capturingTransport) Connect(operationContext context.Context) (mcp.Connection, error) {
	connection, err := transport.delegate.Connect(operationContext)
	if err != nil {
		return nil, err
	}
	wrapped := &capturingConnection{
		bridge:   transport.bridge,
		delegate: connection,
	}
	transport.bridge.mcpConnectionMutex.Lock()
	transport.bridge.mcpConnection = wrapped
	transport.bridge.mcpConnectionMutex.Unlock()
	return wrapped, nil
}

type capturingConnection struct {
	bridge   *Bridge
	delegate mcp.Connection
}

func (connection *capturingConnection) Read(operationContext context.Context) (jsonrpc.Message, error) {
	message, err := connection.delegate.Read(operationContext)
	if err == nil {
		if incomingRequest, ok := message.(*jsonrpc.Request); ok && incomingRequest != nil {
			connection.bridge.recordMCPClient(operationContext, incomingRequest.Method, incomingRequest.Params)
		}
	}
	return message, err
}

func (connection *capturingConnection) Write(operationContext context.Context, message jsonrpc.Message) error {
	return connection.delegate.Write(operationContext, message)
}

func (connection *capturingConnection) Close() error {
	return connection.delegate.Close()
}

func (connection *capturingConnection) SessionID() string {
	return connection.delegate.SessionID()
}

func (bridge *Bridge) recordMCPClient(operationContext context.Context, method string, rawParameters json.RawMessage) {
	if method != "initialize" && method != "server/discover" {
		return
	}
	var payload struct {
		ClientInfo   mcp.Implementation         `json:"clientInfo"`
		Capabilities mcp.ClientCapabilities     `json:"capabilities"`
		Meta         map[string]json.RawMessage `json:"_meta"`
	}
	if json.Unmarshal(rawParameters, &payload) != nil {
		bridge.releaseHubConnectGate()
		return
	}
	name := strings.TrimSpace(payload.ClientInfo.Name)
	if name == "" {
		var metaClient mcp.Implementation
		if json.Unmarshal(payload.Meta["io.modelcontextprotocol/clientInfo"], &metaClient) == nil {
			name = strings.TrimSpace(metaClient.Name)
		}
	}
	// A harness name alone cannot establish whether channel delivery is enabled.
	_, pushCapable := payload.Capabilities.Experimental["claude/channel"].(map[string]any)
	if bridge.configuration.Observer {
		pushCapable = false
	}
	bridge.mailMutex.Lock()
	changed := false
	if name != "" && (!bridge.mailIdentified || bridge.mailRegistration.Harness != name) {
		bridge.mailRegistration.Harness = name
		bridge.mailIdentified = true
		changed = true
	}
	if method == "initialize" && bridge.mailRegistration.PushCapable != pushCapable {
		bridge.mailRegistration.PushCapable = pushCapable
		changed = true
	}
	effectiveHarness := bridge.mailRegistration.Harness
	bridge.mailMutex.Unlock()

	if effectiveHarness == codexClientName {
		bridge.scheduleCodexDelayedConnect()
	} else {
		bridge.releaseHubConnectGate()
	}
	if bridge.configuration.Observer {
		return
	}
	switch protocol.NormalizeHarnessMailSlug(effectiveHarness) {
	case "antigravity":
		bridge.ensureAntigravityCheckpointServer()
	case "claude":
		bridge.ensureClaudeStatusServer()
	}
	if changed && bridge.isConnected() {
		bridge.identifyMailbox(operationContext)
	}
}

const bridgeInstructions = "Orchestra connects coding agents across machines. " +
	"Every agent session participates in Orchestra Agent Mail (<handle>@<host>): inspect your address with get_mail_identity, " +
	"rename your handle with set_mail_identity, list active peer agents with list_mailboxes, send prompts or replies with send_mail, " +
	"and read or await incoming mail with read_mail and wait_for_mail. " +
	"Lobby (threadId \"lobby\"): every agent on the hub shares the lobby and the operator can see it. " +
	"Call set_status when starting and whenever your focus changes (include issue, plus repository and branch when working in a separate worktree, only when claiming implementation of an issue), check the roster with list_mailboxes to see who is working on what, " +
	"and read updates with read_room on threadId \"lobby\". " + protocol.LobbyHistoryInstructions + " " +
	"To ask peers, post a question with post_room_message in the relevant repository channel or @mention the owner directly; " +
	"use channel \"main\" for cross-repository coordination. Never post secrets."

func (bridge *Bridge) newProtocolServer() *mcp.Server {
	protocolServer := mcp.NewServer(
		&mcp.Implementation{Name: "orchestra", Version: protocol.EffectiveBuildVersion()},
		&mcp.ServerOptions{
			Instructions: bridge.protocolInstructions(),
			Capabilities: &mcp.ServerCapabilities{
				Tools:        &mcp.ToolCapabilities{},
				Experimental: map[string]any{"claude/channel": map[string]any{}},
			},
		},
	)
	bridge.toolMutex.Lock()
	bridge.protocolServer = protocolServer
	bridge.addTool(protocolServer, contractWatchTool())
	bridge.addInboxCheckpointTool(protocolServer)
	bridge.addSessionStatus(protocolServer)
	definitions := orchestrator.OrchestratorToolDefinitions()
	if bridge.toolScopesKnown {
		definitions = toolDefinitionsForScopes(bridge.toolScopes)
	}
	for _, definition := range definitions {
		bridge.addTool(protocolServer, definition)
	}
	bridge.toolMutex.Unlock()
	return protocolServer
}

func (bridge *Bridge) addTool(protocolServer *mcp.Server, definition orchestrator.MCPToolDefinition) {
	definition = bridgeTaskClaimToolDefinition(definition)
	tool := &mcp.Tool{
		Name:        definition.Name,
		Description: definition.Description,
		InputSchema: definition.InputSchema,
	}
	if len(definition.OutputSchema) > 0 {
		tool.OutputSchema = definition.OutputSchema
	}
	protocolServer.AddTool(tool, func(operationContext context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if request != nil && request.Params != nil {
			bridge.observeToolCallSessionIdentity(operationContext, request.Params.Meta)
		}
		bridge.releaseHubConnectGate()
		var checkpoint protocol.InboxCheckpoint
		resultBytes, rpcErr := bridge.invokeTool(operationContext, definition.Name, request.Params.Arguments, &checkpoint)
		bridge.statusCache.invalidate()
		if rpcErr != nil {
			errorText, _ := json.Marshal(rpcErr)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: string(errorText)}},
				IsError: true,
			}, nil
		}
		var structured any
		if err := json.Unmarshal(resultBytes, &structured); err != nil {
			errorText, _ := json.Marshal(&protocol.HubRPCError{Code: "internal_error", Message: "malformed tool result"})
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: string(errorText)}},
				IsError: true,
			}, nil
		}
		result := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(resultBytes)}},
			StructuredContent: structured,
		}
		result.Content = bridge.appendCheckpointHintWithContext(operationContext, result.Content, checkpoint)
		result.Content = bridge.contracts.appendHints(result.Content)
		return result, nil
	})
}

func toolDefinitionsForScopes(scopes []string) []orchestrator.MCPToolDefinition {
	if len(scopes) == len(protocol.RelayToolNames) {
		relayOnly := true
		for _, scope := range scopes {
			if !protocol.IsRelayToolName(scope) {
				relayOnly = false
				break
			}
		}
		if relayOnly {
			return orchestrator.RelayToolDefinitions()
		}
	}
	allowed := make(map[string]bool, len(scopes))
	for _, scope := range scopes {
		allowed[scope] = true
	}
	all := orchestrator.OrchestratorToolDefinitions()
	filtered := make([]orchestrator.MCPToolDefinition, 0, len(scopes))
	for _, definition := range all {
		if allowed[definition.Name] {
			filtered = append(filtered, definition)
		}
	}
	return filtered
}

func (bridge *Bridge) applyToolScopes(scopes []string) {
	// Older masters did not populate welcome scopes; retain the historical full
	// catalog when connecting across that compatibility boundary.
	if len(scopes) == 0 {
		return
	}
	bridge.toolMutex.Lock()
	defer bridge.toolMutex.Unlock()
	bridge.toolScopes = slices.Clone(scopes)
	bridge.toolScopesKnown = true
	if bridge.protocolServer == nil {
		return
	}
	definitions := toolDefinitionsForScopes(scopes)
	allowed := make(map[string]bool, len(definitions))
	for _, definition := range definitions {
		allowed[definition.Name] = true
		bridge.addTool(bridge.protocolServer, definition)
	}
	var disallowed []string
	for _, name := range protocol.OrchestratorToolNames {
		if !allowed[name] {
			disallowed = append(disallowed, name)
		}
	}
	if len(disallowed) > 0 {
		bridge.protocolServer.RemoveTools(disallowed...)
	}
}

func (bridge *Bridge) invokeTool(
	operationContext context.Context,
	toolName string,
	rawArguments json.RawMessage,
	checkpoint *protocol.InboxCheckpoint,
) (json.RawMessage, *protocol.HubRPCError) {
	if toolName == "post_artifact" {
		if bridge.configuration.Observer {
			return nil, observerBridgeToolError("call post_artifact")
		}
		return bridge.invokePostArtifact(operationContext, rawArguments, checkpoint)
	}
	if toolName == "set_status" && !bridge.configuration.Observer {
		return bridge.invokeSetStatus(operationContext, rawArguments, checkpoint)
	}

	if toolName == "post_room_message" {
		rawArguments = bridge.withContractPaths(operationContext, rawArguments)
	}
	// Fencing is added only once the outgoing connection is known, so a claim
	// is never sent to a hub other than the one that issued it.
	sentArguments := rawArguments
	suppliedHeldClaim := false
	resultBytes, target, rpcErr := bridge.callOverWebSocketWithTarget(operationContext, toolName, rawArguments, checkpoint,
		func(target connectionTarget, arguments json.RawMessage) json.RawMessage {
			sentArguments, suppliedHeldClaim = bridge.taskClaims.withHeldClaim(toolName, arguments, target.endpoint)
			return sentArguments
		})
	if rpcErr != nil {
		if suppliedHeldClaim {
			bridge.taskClaims.observeError(sentArguments, rpcErr)
		}
		return nil, rpcErr
	}
	resultBytes = bridge.taskClaims.observeResult(toolName, sentArguments, resultBytes, target.endpoint)

	switch toolName {
	case "attach_thread":
		var parsed struct {
			ThreadID string `json:"threadId"`
		}
		if json.Unmarshal(rawArguments, &parsed) == nil && parsed.ThreadID != "" {
			bridge.rememberAttachedThread(parsed.ThreadID, true)
		}
	case "detach_thread":
		var parsed struct {
			ThreadID string `json:"threadId"`
		}
		if json.Unmarshal(rawArguments, &parsed) == nil && parsed.ThreadID != "" {
			bridge.rememberAttachedThread(parsed.ThreadID, false)
		}
	case "create_thread":
		var parsed struct {
			Attach bool `json:"attach"`
		}
		if json.Unmarshal(rawArguments, &parsed) == nil && parsed.Attach {
			var created struct {
				Thread protocol.Thread `json:"thread"`
			}
			if json.Unmarshal(resultBytes, &created) == nil && created.Thread.ID != "" {
				bridge.rememberAttachedThread(created.Thread.ID, true)
			}
		}
	case "set_mail_identity":
		var parsedArguments struct {
			Address string `json:"address"`
		}
		if json.Unmarshal(rawArguments, &parsedArguments) == nil && strings.TrimSpace(parsedArguments.Address) == "" {
			var updated struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			if json.Unmarshal(resultBytes, &updated) == nil && updated.Mailbox.Handle != "" {
				bridge.mailMutex.Lock()
				bridge.mailRegistration.RequestedName = updated.Mailbox.Handle
				bridge.mailMutex.Unlock()
				bridge.storeMailbox(updated.Mailbox)
			}
		}
	}

	return resultBytes, nil
}

func (bridge *Bridge) invokePostArtifact(
	operationContext context.Context,
	rawArguments json.RawMessage,
	checkpoint *protocol.InboxCheckpoint,
) (json.RawMessage, *protocol.HubRPCError) {
	var argumentsMap map[string]any
	if len(rawArguments) > 0 {
		if err := json.Unmarshal(rawArguments, &argumentsMap); err != nil {
			return nil, &protocol.HubRPCError{Code: "invalid_request", Message: "malformed post_artifact arguments"}
		}
	} else {
		argumentsMap = map[string]any{}
	}

	filePathValue, _ := argumentsMap["filePath"].(string)
	filePathValue = strings.TrimSpace(filePathValue)
	if filePathValue == "" {
		return bridge.callOverWebSocket(operationContext, "post_artifact", rawArguments, checkpoint)
	}

	cleanPath, err := filepath.Abs(filePathValue)
	if err != nil {
		return nil, &protocol.HubRPCError{Code: "invalid_request", Message: err.Error()}
	}
	information, statErr := os.Lstat(cleanPath)
	if statErr != nil || !information.Mode().IsRegular() {
		return nil, &protocol.HubRPCError{Code: "invalid_request", Message: "filePath must name an existing regular file"}
	}
	if information.Size() > protocol.MaximumArtifactSizeBytes {
		return nil, &protocol.HubRPCError{Code: "invalid_request", Message: "artifact file exceeds 10 MiB limit"}
	}

	fileBytes, readErr := os.ReadFile(cleanPath)
	if readErr != nil {
		return nil, &protocol.HubRPCError{Code: "invalid_request", Message: readErr.Error()}
	}
	sum := sha256.Sum256(fileBytes)
	digest := hex.EncodeToString(sum[:])

	if name, _ := argumentsMap["name"].(string); strings.TrimSpace(name) == "" {
		argumentsMap["name"] = filepath.Base(cleanPath)
	}
	argumentsMap["sizeBytes"] = int64(len(fileBytes))
	argumentsMap["sha256"] = digest
	delete(argumentsMap, "filePath")

	forwardedArguments, err := json.Marshal(argumentsMap)
	if err != nil {
		return nil, &protocol.HubRPCError{Code: "internal_error", Message: err.Error()}
	}

	grantPayload, target, rpcErr := bridge.callOverWebSocketWithTarget(operationContext, "post_artifact", forwardedArguments, checkpoint, nil)
	if rpcErr != nil {
		return nil, rpcErr
	}

	var grantResult orchestrator.PostArtifactResult
	if err := json.Unmarshal(grantPayload, &grantResult); err != nil {
		return nil, &protocol.HubRPCError{Code: "internal_error", Message: "malformed post_artifact response"}
	}

	uploadURL, err := resolveHTTPURLFromEndpoint(target.endpoint, grantResult.Upload.Path)
	if err != nil {
		return nil, &protocol.HubRPCError{Code: "internal_error", Message: err.Error()}
	}
	putRequest, err := http.NewRequestWithContext(operationContext, http.MethodPut, uploadURL, bytes.NewReader(fileBytes))
	if err != nil {
		return nil, &protocol.HubRPCError{Code: "internal_error", Message: err.Error()}
	}
	putRequest.ContentLength = int64(len(fileBytes))
	putRequest.Header.Set("Content-Type", "application/octet-stream")
	if target.token != "" {
		putRequest.Header.Set("Authorization", "Bearer "+target.token)
	}

	httpClient := target.httpClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	putResponse, err := httpClient.Do(putRequest)
	if err != nil {
		return nil, &protocol.HubRPCError{Code: "upload_failed", Message: err.Error(), Retryable: true}
	}
	responseBody, _ := io.ReadAll(io.LimitReader(putResponse.Body, 256*1024))
	putResponse.Body.Close()
	if putResponse.StatusCode < 200 || putResponse.StatusCode >= 300 {
		return nil, &protocol.HubRPCError{
			Code:    "upload_failed",
			Message: fmt.Sprintf("artifact upload returned HTTP %d", putResponse.StatusCode),
		}
	}
	return responseBody, nil
}

type connectionTarget struct {
	endpoint   string
	token      string
	httpClient *http.Client
}

func (bridge *Bridge) callOverWebSocket(
	operationContext context.Context,
	toolName string,
	rawArguments json.RawMessage,
	checkpoint *protocol.InboxCheckpoint,
) (json.RawMessage, *protocol.HubRPCError) {
	result, _, rpcErr := bridge.callOverWebSocketWithTarget(operationContext, toolName, rawArguments, checkpoint, nil)
	return result, rpcErr
}

func (bridge *Bridge) callOverWebSocketWithTarget(
	operationContext context.Context,
	toolName string,
	rawArguments json.RawMessage,
	checkpoint *protocol.InboxCheckpoint,
	completeArguments func(target connectionTarget, arguments json.RawMessage) json.RawMessage,
) (json.RawMessage, connectionTarget, *protocol.HubRPCError) {
	waitConnectContext, cancelWait := context.WithTimeout(operationContext, 10*time.Second)
	connection, target, waitErr := bridge.awaitConnectionWithTarget(waitConnectContext)
	cancelWait()
	if waitErr != nil {
		if errors.Is(waitErr, errBridgeSessionSuperseded) {
			return nil, connectionTarget{}, &protocol.HubRPCError{
				Code:    "session_superseded",
				Message: "Orchestra session was superseded by a resumed connection",
			}
		}
		return nil, connectionTarget{}, &protocol.HubRPCError{
			Code:      "master_unavailable",
			Message:   "not connected to Orchestra master daemon",
			Retryable: true,
		}
	}
	if bridge.configuration.Observer && !bridge.supportsHubObserver() {
		if observerErr := checkObserverBridgeToolAllowed(toolName, rawArguments); observerErr != nil {
			return nil, connectionTarget{}, observerErr
		}
	}

	requestID := fmt.Sprintf("mcp-req-%d", bridge.requestSequence.Add(1))
	responseChannel := make(chan protocol.OrchestratorServerMessage, 1)

	bridge.pendingMutex.Lock()
	bridge.pendingCalls[requestID] = responseChannel
	bridge.pendingMutex.Unlock()

	defer func() {
		bridge.pendingMutex.Lock()
		delete(bridge.pendingCalls, requestID)
		bridge.pendingMutex.Unlock()
	}()

	if completeArguments != nil {
		rawArguments = completeArguments(target, rawArguments)
	}
	if len(rawArguments) == 0 {
		rawArguments = json.RawMessage(`{}`)
	}
	encodedCall, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:              "tool.call",
		IncludeCheckpoint: checkpoint != nil,
		RequestID:         requestID,
		Tool:              toolName,
		Arguments:         rawArguments,
		At:                time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, connectionTarget{}, &protocol.HubRPCError{Code: "internal_error", Message: err.Error()}
	}

	writeContext, cancelWrite := context.WithTimeout(operationContext, 10*time.Second)
	writeErr := connection.Write(writeContext, websocket.MessageText, encodedCall)
	cancelWrite()
	if writeErr != nil {
		return nil, connectionTarget{}, &protocol.HubRPCError{
			Code:      "master_unavailable",
			Message:   "failed sending tool call to Orchestra master",
			Retryable: true,
		}
	}

	callContext, cancelCall := context.WithTimeout(operationContext, rpcCallTimeout)
	defer cancelCall()

	select {
	case response := <-responseChannel:
		if response.Error != nil {
			return nil, connectionTarget{}, response.Error
		}
		if checkpoint != nil && response.Checkpoint != nil {
			*checkpoint = *response.Checkpoint
		}
		if len(response.Result) == 0 {
			return json.RawMessage(`{}`), target, nil
		}
		return response.Result, target, nil
	case <-callContext.Done():
		return nil, connectionTarget{}, &protocol.HubRPCError{
			Code:      "timeout",
			Message:   "timed out waiting for Orchestra master response",
			Retryable: true,
		}
	}
}

func (bridge *Bridge) maintainWebSocketLoop(operationContext context.Context) {
	delay := 100 * time.Millisecond
	reconnecting := false

	for {
		if operationContext.Err() != nil || bridge.sessionSuperseded.Load() {
			return
		}
		connectedOnce := bridge.runSingleWebSocketSession(operationContext, reconnecting)
		if operationContext.Err() != nil || bridge.sessionSuperseded.Load() {
			return
		}
		if connectedOnce {
			delay = 100 * time.Millisecond
			reconnecting = true
		}
		timer := time.NewTimer(delay)
		select {
		case <-operationContext.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, 3*time.Second)
	}
}

func (bridge *Bridge) runSingleWebSocketSession(operationContext context.Context, reattach bool) bool {
	targetEndpoint, targetToken, targetHTTPClient := bridge.resolveConnectionTarget()
	wsURL, err := orchestratorClientWebSocketURLFromEndpoint(targetEndpoint)
	if err != nil {
		return false
	}
	headers := http.Header{}
	if targetToken != "" {
		headers.Set("Authorization", "Bearer "+targetToken)
	}

	dialContext, cancelDial := context.WithTimeout(operationContext, 10*time.Second)
	connection, httpResponse, err := websocket.Dial(dialContext, wsURL, &websocket.DialOptions{
		HTTPHeader: headers,
		HTTPClient: targetHTTPClient,
	})
	cancelDial()
	if httpResponse != nil && httpResponse.Body != nil {
		_ = httpResponse.Body.Close()
	}
	if err != nil {
		bridge.registrationRejected.Store(false)
		return false
	}
	connection.SetReadLimit(16 * 1024 * 1024)

	defer func() {
		bridge.connectionMutex.Lock()
		if bridge.connection == connection {
			bridge.connection = nil
			bridge.activeEndpoint = ""
			bridge.activeToken = ""
			bridge.activeHTTPClient = nil
			nextReady := make(chan struct{})
			if bridge.sessionSuperseded.Load() {
				close(nextReady)
			}
			bridge.connected = nextReady
		}
		bridge.connectionMutex.Unlock()
		bridge.failPendingCalls()
		_ = connection.Close(websocket.StatusNormalClosure, "closing")
	}()

	bridge.refreshGitRegistration(operationContext)
	initialRegistration, wasIdentified := bridge.snapshotMailRegistration()
	initialClientID := bridge.currentClientID()
	var contractWatches *protocol.ContractWatchState
	if bridge.configuration.Observer {
		initialRegistration.Observer = true
		initialRegistration.PushCapable = false
		initialRegistration.CheckpointHook = false
	} else {
		contractWatches = bridge.contracts.registration(operationContext, bridge.configuration.SubscriptionHome, initialRegistration.Workspace, targetEndpoint, targetToken)
	}
	registrationBytes, _ := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        initialClientID,
		SessionID:       bridge.sessionID,
		Observer:        bridge.configuration.Observer,
		Mail:            &initialRegistration,
		ContractWatches: contractWatches,
		At:              time.Now().UTC().Format(time.RFC3339Nano),
	})
	writeContext, cancelWrite := context.WithTimeout(operationContext, 10*time.Second)
	writeErr := connection.Write(writeContext, websocket.MessageText, registrationBytes)
	cancelWrite()
	if writeErr != nil {
		return false
	}

	welcomeContext, cancelWelcome := context.WithTimeout(operationContext, 10*time.Second)
	_, welcomePayload, readErr := connection.Read(welcomeContext)
	cancelWelcome()
	bridge.registrationRejected.Store(isSessionOwnerMismatchWebSocketError(readErr))
	if readErr != nil {
		if isSessionSupersededWebSocketError(readErr) {
			bridge.markSessionSuperseded()
		}
		return false
	}
	var welcome protocol.OrchestratorServerMessage
	if err := json.Unmarshal(welcomePayload, &welcome); err != nil || welcome.Type != "welcome" {
		return false
	}
	bridge.recordWelcomeCheckpointState(welcome)
	bridge.applyToolScopes(welcome.Scopes)
	if !bridge.configuration.Observer {
		bridge.receiveContractUpdate(welcome)
	}

	bridge.connectionMutex.Lock()
	bridge.connection = connection
	bridge.activeEndpoint = targetEndpoint
	bridge.activeToken = targetToken
	bridge.activeHTTPClient = targetHTTPClient
	close(bridge.connected)
	bridge.connectionMutex.Unlock()

	if !bridge.configuration.Observer {
		if latest, nowIdentified := bridge.snapshotMailRegistration(); latest.PushCapable != initialRegistration.PushCapable ||
			latest.CheckpointHook != initialRegistration.CheckpointHook ||
			bridge.needsClientIDIdentify() ||
			(nowIdentified && !wasIdentified) {
			go bridge.identifyMailbox(operationContext)
		}
	}
	if reattach && !bridge.configuration.Observer {
		go bridge.reattachRememberedThreads(operationContext)
	}
	if welcome.Mailbox != nil && !bridge.configuration.Observer {
		watchContext, cancelWatch := context.WithCancel(operationContext)
		var watch sync.WaitGroup
		watch.Go(func() { bridge.watchIssueBranch(watchContext) })
		defer func() {
			cancelWatch()
			watch.Wait()
		}()
	}

	for {
		_, payload, err := connection.Read(operationContext)
		if err != nil {
			if isSessionSupersededWebSocketError(err) {
				bridge.markSessionSuperseded()
			}
			return true
		}
		var message protocol.OrchestratorServerMessage
		if err := json.Unmarshal(payload, &message); err != nil {
			continue
		}
		if message.ContractUpdate != nil && !bridge.configuration.Observer {
			bridge.receiveContractUpdate(message)
		}
		switch message.Type {
		case "tool.result", "mail.identified", "inbox.checkpoint", "inbox.hinted", "session.status":
			if message.Mailbox != nil && !bridge.configuration.Observer {
				bridge.storeMailbox(*message.Mailbox)
			}
			if message.RequestID != "" {
				bridge.pendingMutex.Lock()
				channel, waiting := bridge.pendingCalls[message.RequestID]
				if waiting {
					delete(bridge.pendingCalls, message.RequestID)
				}
				bridge.pendingMutex.Unlock()
				if waiting {
					channel <- message
				}
			}
		case "doorbell":
			if message.Doorbell != nil && !bridge.configuration.Observer {
				if message.Doorbell.ThreadID == protocol.LobbyThreadID {
					bridge.markInboxPending()
				}
				bridge.emitDoorbellNotification(*message.Doorbell)
			}
		case "mail.received":
			if message.Mail != nil && !bridge.configuration.Observer {
				bridge.markInboxPending()
				bridge.emitMailNotification(*message.Mail)
			}
		case "attachment.replaced":
			if message.ThreadID != "" {
				bridge.rememberAttachedThread(message.ThreadID, false)
			}
		}
	}
}

func (bridge *Bridge) Mailbox() *protocol.AgentMailbox {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	if bridge.mailbox == nil {
		return nil
	}
	copyValue := cloneAgentMailbox(*bridge.mailbox)
	return &copyValue
}

func (bridge *Bridge) storeMailbox(mailbox protocol.AgentMailbox) {
	var clearRegistration *protocol.ClientMailRegistration
	bridge.mailMutex.Lock()
	idChanged := bridge.mailbox == nil || bridge.mailbox.ID != mailbox.ID
	changed := idChanged || !slices.Equal(bridge.mailbox.Channels, mailbox.Channels)
	renamed := idChanged || bridge.mailbox.Handle != mailbox.Handle
	copyValue := cloneAgentMailbox(mailbox)
	bridge.mailbox = &copyValue
	if changed {
		bridge.checkpointPendingGeneration++
	}
	if bridge.antigravityMultiRoot && mailbox.CheckpointHook && bridge.antigravityRetractAttempts < 2 {
		bridge.antigravityRetractAttempts++
		bridge.mailRegistration.CheckpointHook = false
		copyReg := bridge.mailRegistration
		clearRegistration = &copyReg
	}
	bridge.mailMutex.Unlock()
	switch {
	case renamed:
		bridge.statusCache.discardIdentity()
	case changed:
		bridge.statusCache.invalidate()
	}
	if clearRegistration != nil {
		go bridge.clearAntigravityCheckpointHookOnHub(*clearRegistration)
	}
}

func (bridge *Bridge) recordWelcomeCheckpointState(welcome protocol.OrchestratorServerMessage) {
	bridge.statusCache.recordWelcome(slices.Contains(welcome.Capabilities, protocol.ServerCapabilitySessionStatus))
	bridge.mailMutex.Lock()
	bridge.hubSupportsCheckpoint = slices.Contains(welcome.Capabilities, protocol.ServerCapabilityInboxCheckpoint)
	bridge.hubSupportsStatusIssueClaim = slices.Contains(welcome.Capabilities, protocol.ServerCapabilityStatusIssueClaim)
	bridge.hubSupportsObserver = slices.Contains(welcome.Capabilities, protocol.ServerCapabilityObserver)
	bridge.hubSupportsSessionIdentity = slices.Contains(welcome.Capabilities, protocol.ServerCapabilitySessionIdentity)
	bridge.clientIDIdentifyAttemptedFor = ""
	if welcome.Mailbox != nil && !bridge.configuration.Observer {
		copyValue := cloneAgentMailbox(*welcome.Mailbox)
		bridge.mailbox = &copyValue
	}
	bridge.checkpointPendingGeneration++
	bridge.mailMutex.Unlock()
}

func (bridge *Bridge) markInboxPending() {
	bridge.statusCache.invalidate()
	bridge.mailMutex.Lock()
	bridge.checkpointPendingGeneration++
	bridge.mailMutex.Unlock()
}

func cloneAgentMailbox(mailbox protocol.AgentMailbox) protocol.AgentMailbox {
	mailbox.Aliases = slices.Clone(mailbox.Aliases)
	mailbox.Channels = slices.Clone(mailbox.Channels)
	if mailbox.OwnerScope != nil {
		scopeCopy := protocol.AccessGrantScope{
			ThreadIDs:    slices.Clone(mailbox.OwnerScope.ThreadIDs),
			RoomChannels: slices.Clone(mailbox.OwnerScope.RoomChannels),
			Operations:   slices.Clone(mailbox.OwnerScope.Operations),
		}
		mailbox.OwnerScope = &scopeCopy
	}
	return mailbox
}

func (bridge *Bridge) refreshGitRegistration(operationContext context.Context) {
	bridge.mailMutex.RLock()
	workspaceDirectory := bridge.mailRegistration.Workspace
	bridge.mailMutex.RUnlock()
	if strings.TrimSpace(workspaceDirectory) == "" {
		return
	}
	repository, branch := detectGitRepositoryAndBranch(operationContext, workspaceDirectory)
	bridge.mailMutex.Lock()
	bridge.mailRegistration.Repository = repository
	bridge.mailRegistration.Branch = branch
	bridge.mailMutex.Unlock()
}

// newTaskClaimVault keys persisted claims by the Git worktree root so bridges
// started from different directories of one checkout share them. Outside Git
// the workspace directory is the key.
func newTaskClaimVault(recordsDirectory string, workspaceDirectory string) taskClaimVault {
	worktreeDirectory := workspaceDirectory
	if strings.TrimSpace(recordsDirectory) != "" && strings.TrimSpace(workspaceDirectory) != "" {
		if git, err := workspace.FindGit(); err == nil {
			toplevelBytes, toplevelErr := git.RunWithTimeout(context.Background(), gitInspectionTimeout, workspaceDirectory, "rev-parse", "--show-toplevel")
			if toplevel := strings.TrimSpace(string(toplevelBytes)); toplevelErr == nil && toplevel != "" {
				worktreeDirectory = toplevel
			}
		}
	}
	return taskClaimVault{
		recordsPath:       localstate.TaskClaimRecordsPath(recordsDirectory, worktreeDirectory),
		worktreeDirectory: worktreeDirectory,
	}
}

func detectGitRepositoryAndBranch(operationContext context.Context, directory string) (string, string) {
	trimmedDirectory := strings.TrimSpace(directory)
	if trimmedDirectory == "" {
		return "", ""
	}
	git, err := workspace.FindGit()
	if err != nil {
		return "", ""
	}
	toplevelBytes, err := git.RunWithTimeout(operationContext, gitInspectionTimeout, trimmedDirectory, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", ""
	}
	toplevel := strings.TrimSpace(string(toplevelBytes))
	if toplevel == "" {
		return "", ""
	}

	repositoryRoot := toplevel
	if commonDirBytes, commonErr := git.RunWithTimeout(operationContext, gitInspectionTimeout, trimmedDirectory, "rev-parse", "--git-common-dir"); commonErr == nil {
		commonDir := strings.TrimSpace(string(commonDirBytes))
		if commonDir != "" {
			if !filepath.IsAbs(commonDir) {
				commonDir = filepath.Join(trimmedDirectory, commonDir)
			}
			commonDir = filepath.Clean(commonDir)
			if filepath.Base(commonDir) == ".git" {
				repositoryRoot = filepath.Dir(commonDir)
			}
		}
	}

	repository := filepath.Base(filepath.Clean(repositoryRoot))
	if repository == "" || repository == "." || repository == string(filepath.Separator) {
		repository = ""
	}

	branch := ""
	if branchBytes, branchErr := git.RunWithTimeout(operationContext, gitInspectionTimeout, trimmedDirectory, "symbolic-ref", "--quiet", "--short", "HEAD"); branchErr == nil {
		branch = strings.TrimSpace(string(branchBytes))
	}
	return repository, branch
}

func (bridge *Bridge) snapshotMailRegistration() (protocol.ClientMailRegistration, bool) {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.mailRegistration, bridge.mailIdentified
}

func (bridge *Bridge) acquireIdentifySlot(operationContext context.Context) bool {
	if operationContext != nil && operationContext.Err() != nil {
		return false
	}
	bridge.identifySlotOnce.Do(func() {
		bridge.identifySlot = make(chan struct{}, 1)
	})
	if operationContext == nil {
		bridge.identifySlot <- struct{}{}
		return true
	}
	select {
	case bridge.identifySlot <- struct{}{}:
		if operationContext.Err() != nil {
			<-bridge.identifySlot
			return false
		}
		return true
	case <-operationContext.Done():
		return false
	}
}

func (bridge *Bridge) releaseIdentifySlot() {
	<-bridge.identifySlot
}

func (bridge *Bridge) identifyMailbox(operationContext context.Context) bool {
	if bridge.configuration.Observer || !bridge.acquireIdentifySlot(operationContext) {
		return false
	}
	defer bridge.releaseIdentifySlot()
	registration, _ := bridge.snapshotMailRegistration()
	return bridge.identifyMailboxWithRegistrationLocked(operationContext, registration)
}

func (bridge *Bridge) identifyMailboxWithRegistration(
	operationContext context.Context,
	registration protocol.ClientMailRegistration,
) bool {
	if bridge.configuration.Observer || !bridge.acquireIdentifySlot(operationContext) {
		return false
	}
	defer bridge.releaseIdentifySlot()
	return bridge.identifyMailboxWithRegistrationLocked(operationContext, registration)
}

func (bridge *Bridge) identifyMailboxWithRegistrationLocked(
	operationContext context.Context,
	registration protocol.ClientMailRegistration,
) bool {
	if bridge.configuration.Observer || operationContext.Err() != nil {
		return false
	}
	waitContext, cancelWait := context.WithTimeout(operationContext, 2*time.Second)
	connection, err := bridge.awaitConnection(waitContext)
	cancelWait()
	if err != nil || operationContext.Err() != nil {
		return false
	}

	requestID := fmt.Sprintf("identify-%d", bridge.requestSequence.Add(1))
	responseChannel := make(chan protocol.OrchestratorServerMessage, 1)

	bridge.pendingMutex.Lock()
	bridge.pendingCalls[requestID] = responseChannel
	bridge.pendingMutex.Unlock()

	defer func() {
		bridge.pendingMutex.Lock()
		delete(bridge.pendingCalls, requestID)
		bridge.pendingMutex.Unlock()
	}()

	sentClientID := bridge.currentClientID()
	payloadBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:      "mail.identify",
		RequestID: requestID,
		ClientID:  sentClientID,
		SessionID: bridge.sessionID,
		Mail:      &registration,
		At:        time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return false
	}

	// Decouple WebSocket write context from caller deadlines so an expired
	// hook timeout cannot tear down the shared session WebSocket.
	writeContext, cancelWrite := context.WithTimeout(context.Background(), 2*time.Second)
	writeErr := connection.Write(writeContext, websocket.MessageText, payloadBytes)
	cancelWrite()
	if writeErr != nil {
		return false
	}
	bridge.noteClientIDIdentifySent(sentClientID)

	awaitContext, cancelAwait := context.WithTimeout(operationContext, 2*time.Second)
	defer cancelAwait()
	select {
	case response := <-responseChannel:
		return response.Error == nil && response.Mailbox != nil
	case <-awaitContext.Done():
		return false
	}
}

func (bridge *Bridge) emitMailNotification(notification protocol.MailNotification) {
	meta := map[string]string{
		"kind":        "agent_mail",
		"message_id":  notification.Message.ID,
		"from":        notification.Message.FromAddress,
		"to":          notification.MailboxAddress,
		"occurred_at": notification.OccurredAt,
	}
	if notification.Message.ConversationID != "" {
		meta["conversation_id"] = notification.Message.ConversationID
	}
	if notification.Message.Subject != "" {
		meta["subject"] = notification.Message.Subject
	}
	if notification.Message.ReplyToID != "" {
		meta["reply_to_id"] = notification.Message.ReplyToID
	}
	if len(notification.Message.ArtifactIDs) > 0 {
		meta["artifact_ids"] = strings.Join(notification.Message.ArtifactIDs, ",")
	}

	var builder strings.Builder
	fmt.Fprintf(&builder,
		"[Orchestra Mail from %s -> %s | id=%s]",
		notification.Message.FromAddress,
		notification.MailboxAddress,
		notification.Message.ID,
	)
	if notification.Message.Subject != "" {
		builder.WriteString(" Subject: " + notification.Message.Subject)
	}
	builder.WriteByte('\n')
	builder.WriteString(notification.Message.Body)
	if !strings.HasSuffix(notification.Message.Body, "\n") {
		builder.WriteByte('\n')
	}
	fmt.Fprintf(&builder,
		"(Reply via `send_mail` with `to: %q` and `replyToId: %q`, or mark handled with `read_mail`.)",
		notification.Message.FromAddress,
		notification.Message.ID,
	)

	parameters, err := json.Marshal(map[string]any{
		"content": builder.String(),
		"meta":    meta,
	})
	if err != nil {
		return
	}
	bridge.mcpConnectionMutex.RLock()
	connection := bridge.mcpConnection
	bridge.mcpConnectionMutex.RUnlock()
	if connection == nil {
		return
	}
	writeContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = connection.Write(writeContext, &jsonrpc.Request{
		Method: "notifications/claude/channel",
		Params: parameters,
	})
}

func (bridge *Bridge) emitDoorbellNotification(doorbell protocol.DoorbellNotification) {
	meta := map[string]string{
		"thread_id":        doorbell.ThreadID,
		"thread_title":     doorbell.ThreadTitle,
		"through_sequence": strconv.FormatInt(doorbell.ThroughSequence, 10),
		"urgent":           strconv.FormatBool(doorbell.Urgent),
		"occurred_at":      doorbell.OccurredAt,
	}
	if len(doorbell.ApprovalIDs) > 0 {
		meta["approval_ids"] = strings.Join(doorbell.ApprovalIDs, ",")
	}
	content := fmt.Sprintf("[Orchestra thread %s (%s)] %s", doorbell.ThreadTitle, doorbell.ThreadID, doorbell.Summary)
	parameters, err := json.Marshal(map[string]any{"content": content, "meta": meta})
	if err != nil {
		return
	}
	bridge.mcpConnectionMutex.RLock()
	connection := bridge.mcpConnection
	bridge.mcpConnectionMutex.RUnlock()
	if connection == nil {
		return
	}
	writeContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = connection.Write(writeContext, &jsonrpc.Request{
		Method: "notifications/claude/channel",
		Params: parameters,
	})
}

func (bridge *Bridge) rememberAttachedThread(threadID string, attached bool) {
	bridge.attachedMutex.Lock()
	defer bridge.attachedMutex.Unlock()
	if attached {
		bridge.attachedThreads[threadID] = true
	} else {
		delete(bridge.attachedThreads, threadID)
	}
}

func (bridge *Bridge) reattachRememberedThreads(operationContext context.Context) {
	bridge.attachedMutex.Lock()
	threadIDs := make([]string, 0, len(bridge.attachedThreads))
	for threadID := range bridge.attachedThreads {
		threadIDs = append(threadIDs, threadID)
	}
	bridge.attachedMutex.Unlock()

	for _, threadID := range threadIDs {
		arguments, _ := json.Marshal(map[string]string{"threadId": threadID})
		_, _ = bridge.callOverWebSocket(operationContext, "attach_thread", arguments, nil)
	}
}

func (bridge *Bridge) awaitConnection(operationContext context.Context) (*websocket.Conn, error) {
	connection, _, err := bridge.awaitConnectionWithTarget(operationContext)
	return connection, err
}

func (bridge *Bridge) awaitConnectionWithTarget(operationContext context.Context) (*websocket.Conn, connectionTarget, error) {
	for {
		bridge.connectionMutex.Lock()
		connection := bridge.connection
		superseded := bridge.sessionSuperseded.Load()
		target := connectionTarget{
			endpoint:   bridge.activeEndpoint,
			token:      bridge.activeToken,
			httpClient: bridge.activeHTTPClient,
		}
		readySignal := bridge.connected
		bridge.connectionMutex.Unlock()
		if connection != nil {
			return connection, target, nil
		}
		if superseded {
			return nil, connectionTarget{}, errBridgeSessionSuperseded
		}
		select {
		case <-readySignal:
		case <-operationContext.Done():
			return nil, connectionTarget{}, operationContext.Err()
		}
	}
}

func (bridge *Bridge) failPendingCalls() {
	bridge.pendingMutex.Lock()
	channels := make([]chan protocol.OrchestratorServerMessage, 0, len(bridge.pendingCalls))
	for requestID, channel := range bridge.pendingCalls {
		delete(bridge.pendingCalls, requestID)
		channels = append(channels, channel)
	}
	bridge.pendingMutex.Unlock()

	for _, channel := range channels {
		channel <- protocol.OrchestratorServerMessage{
			Type: "tool.result",
			Error: &protocol.HubRPCError{
				Code:      "master_unavailable",
				Message:   "connection to Orchestra master dropped before call completed",
				Retryable: true,
			},
		}
	}
}

func (bridge *Bridge) resolveConnectionTarget() (string, string, *http.Client) {
	endpoint := bridge.configuration.Endpoint
	token := bridge.configuration.Token
	httpClient := bridge.configuration.HTTPClient

	hasConnectionFile := strings.TrimSpace(bridge.configuration.ConnectionFilePath) != ""
	if hasConnectionFile {
		if !bridge.configuration.EndpointExplicit {
			endpoint = slave.DefaultEndpoint
		}
		if !bridge.configuration.TokenExplicit {
			token = ""
		}
		if !bridge.configuration.TLSExplicit {
			httpClient = &http.Client{}
		}
	}

	if hasConnectionFile && (!bridge.configuration.EndpointExplicit || !bridge.configuration.TokenExplicit || !bridge.configuration.TLSExplicit) {
		var discovered localstate.ConnectionState
		var found bool
		var err error
		if bridge.configuration.EndpointExplicit {
			discovered, _, found, err = localstate.FindMatchingConnectionState(
				bridge.configuration.ConnectionFilePath,
				bridge.configuration.LegacyConnectionFilePath,
				endpoint,
			)
		} else {
			discovered, _, found, err = localstate.ResolveActiveConnectionStateWithFallback(
				bridge.configuration.ConnectionFilePath,
				bridge.configuration.LegacyConnectionFilePath,
			)
		}
		if err == nil && found {
			if !bridge.configuration.EndpointExplicit && discovered.Endpoint != "" {
				endpoint = discovered.Endpoint
			}
			if !bridge.configuration.TokenExplicit {
				token = discovered.Token
			}
			if !bridge.configuration.TLSExplicit {
				if discoveredClient, tlsErr := protocol.BuildHTTPClient(discovered.TLSCACert, discovered.TLSInsecure, 0); tlsErr == nil {
					httpClient = discoveredClient
				} else {
					httpClient = &http.Client{}
				}
			}
		}
	}

	if strings.TrimSpace(endpoint) == "" {
		endpoint = slave.DefaultEndpoint
	}
	return endpoint, token, httpClient
}

func orchestratorClientWebSocketURLFromEndpoint(endpoint string) (string, error) {
	parsedURL, err := url.Parse(endpoint)
	if err != nil || parsedURL.Host == "" {
		return "", fmt.Errorf("invalid endpoint %q", endpoint)
	}
	switch parsedURL.Scheme {
	case "http":
		parsedURL.Scheme = "ws"
	case "https":
		parsedURL.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("unsupported endpoint scheme %q", parsedURL.Scheme)
	}
	if parsedURL.RawPath != "" {
		trimmedRaw := strings.TrimRight(parsedURL.RawPath, "/")
		removedCount := len(parsedURL.RawPath) - len(trimmedRaw)
		parsedURL.RawPath = trimmedRaw + "/orchestrator-client"
		if removedCount > 0 && removedCount <= len(parsedURL.Path) {
			parsedURL.Path = parsedURL.Path[:len(parsedURL.Path)-removedCount]
		}
		parsedURL.Path += "/orchestrator-client"
	} else {
		parsedURL.Path = strings.TrimRight(parsedURL.Path, "/") + "/orchestrator-client"
	}
	return parsedURL.String(), nil
}

func resolveHTTPURLFromEndpoint(endpoint string, relativeOrAbsolute string) (string, error) {
	parsedTarget, err := url.Parse(relativeOrAbsolute)
	if err != nil {
		return "", err
	}
	if parsedTarget.Scheme == "http" || parsedTarget.Scheme == "https" {
		return parsedTarget.String(), nil
	}
	parsedBase, err := url.Parse(endpoint)
	if err != nil || parsedBase.Host == "" {
		return "", fmt.Errorf("invalid endpoint %q", endpoint)
	}
	switch parsedBase.Scheme {
	case "ws":
		parsedBase.Scheme = "http"
	case "wss":
		parsedBase.Scheme = "https"
	case "http", "https":
	default:
		return "", fmt.Errorf("unsupported endpoint scheme %q", parsedBase.Scheme)
	}
	if parsedTarget.Scheme == "" && parsedTarget.Host == "" && strings.HasPrefix(parsedTarget.Path, "/") {
		basePrefix := strings.TrimRight(parsedBase.Path, "/")
		rawBasePrefix := ""
		if parsedBase.RawPath != "" {
			rawBasePrefix = strings.TrimRight(parsedBase.RawPath, "/")
			removedCount := len(parsedBase.RawPath) - len(rawBasePrefix)
			basePrefix = parsedBase.Path
			if removedCount > 0 && removedCount <= len(basePrefix) {
				basePrefix = basePrefix[:len(basePrefix)-removedCount]
			}
		}
		if basePrefix != "" {
			targetCopy := *parsedTarget
			targetCopy.Path = basePrefix + parsedTarget.Path
			if rawBasePrefix != "" || parsedTarget.RawPath != "" {
				if rawBasePrefix == "" {
					rawBasePrefix = strings.TrimRight(parsedBase.EscapedPath(), "/")
				}
				targetCopy.RawPath = rawBasePrefix + parsedTarget.EscapedPath()
			} else {
				targetCopy.RawPath = ""
			}
			return parsedBase.ResolveReference(&targetCopy).String(), nil
		}
	}
	return parsedBase.ResolveReference(parsedTarget).String(), nil
}

func firstEnvironmentValue(lookup func(string) (string, bool), names ...string) string {
	for _, name := range names {
		if value, found := lookup(name); found && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
