package localstate_test

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

func TestEnsureMasterTokenAndConnectionState(t *testing.T) {
	temporaryHome := t.TempDir()
	dataDirectory := filepath.Join(temporaryHome, ".local", "share", "orchestra", "master")

	generatedToken, tokenPath, generated, err := localstate.EnsureMasterToken(dataDirectory, "")
	require.NoError(t, err)
	require.True(t, generated)
	require.Len(t, generatedToken, 64)
	require.Equal(t, filepath.Join(dataDirectory, "token"), tokenPath)

	if runtime.GOOS != "windows" {
		information, statErr := os.Stat(tokenPath)
		require.NoError(t, statErr)
		require.Equal(t, os.FileMode(0o600), information.Mode().Perm())
	}

	reusedToken, _, reusedGenerated, err := localstate.EnsureMasterToken(dataDirectory, "")
	require.NoError(t, err)
	require.False(t, reusedGenerated)
	require.Equal(t, generatedToken, reusedToken)

	overrideToken, _, overrideGenerated, err := localstate.EnsureMasterToken(dataDirectory, "explicit-token-value")
	require.NoError(t, err)
	require.False(t, overrideGenerated)
	require.Equal(t, "explicit-token-value", overrideToken)

	persistedStillSame, _, _, err := localstate.EnsureMasterToken(dataDirectory, "")
	require.NoError(t, err)
	require.Equal(t, generatedToken, persistedStillSame)

	environment := map[string]string{"HOME": temporaryHome}
	lookupEnvironment := func(name string) (string, bool) {
		value, found := environment[name]
		return value, found
	}

	connectionPath := localstate.ResolveConnectionFilePath(lookupEnvironment)
	require.Equal(t, filepath.Join(temporaryHome, ".local", "share", "orchestra", "connection.json"), connectionPath)

	require.Empty(t, localstate.ResolveConnectionFilePath(func(string) (string, bool) {
		return "", false
	}))

	err = localstate.WriteConnectionState(connectionPath, localstate.ConnectionState{
		Endpoint:      "http://100.64.10.20:8787",
		Token:         generatedToken,
		DataDirectory: dataDirectory,
		ProcessID:     4242,
	})
	require.NoError(t, err)

	if runtime.GOOS != "windows" {
		information, statErr := os.Stat(connectionPath)
		require.NoError(t, statErr)
		require.Equal(t, os.FileMode(0o600), information.Mode().Perm())
	}

	loaded, found, err := localstate.ReadConnectionState(connectionPath)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "http://100.64.10.20:8787", loaded.Endpoint)
	require.Equal(t, generatedToken, loaded.Token)
	require.Equal(t, 4242, loaded.ProcessID)
}

func TestLocalDialEndpoint(t *testing.T) {
	cases := []struct {
		scheme   string
		bound    string
		expected string
	}{
		{scheme: "http", bound: "0.0.0.0:8787", expected: "http://127.0.0.1:8787"},
		{scheme: "https", bound: "[::]:8787", expected: "https://127.0.0.1:8787"},
		{scheme: "http", bound: "127.0.0.1:8787", expected: "http://127.0.0.1:8787"},
		{scheme: "http", bound: "100.64.0.9:8787", expected: "http://100.64.0.9:8787"},
		{scheme: "https", bound: "[fd7a:115c:a1e0::1]:8787", expected: "https://[fd7a:115c:a1e0::1]:8787"},
	}
	for _, testCase := range cases {
		require.Equal(t, testCase.expected, localstate.LocalDialEndpoint(testCase.scheme, testCase.bound))
	}
}

func TestInstallInspectAndUninstallHarnessMCPConfigs(t *testing.T) {
	temporaryHome := t.TempDir()

	claudePath := filepath.Join(temporaryHome, ".claude.json")
	require.NoError(t, os.WriteFile(claudePath, []byte(`{
  "numStartups": 12,
  "mcpServers": {
    "github": {
      "command": "gh-mcp"
    },
    "orchestra": {
      "command": "orchestra",
      "args": ["mcp", "--endpoint", "http://100.64.0.1:8787"],
      "env": {
        "ORCHESTRA_TOKEN": "stale-token"
      }
    }
  }
}
`), 0o600))

	codexDirectory := filepath.Join(temporaryHome, ".codex")
	require.NoError(t, os.MkdirAll(codexDirectory, 0o755))
	codexPath := filepath.Join(codexDirectory, "config.toml")
	require.NoError(t, os.WriteFile(codexPath, []byte(`# User codex settings
model = "gpt-5-codex"

[mcp_servers.github]
command = "gh-mcp"

[mcp_servers.orchestra]
command = "orchestra"
args = ["mcp", "--endpoint", "http://100.64.0.1:8787"]

[mcp_servers.orchestra.env]
ORCHESTRA_TOKEN = "stale-token"

[projects."/Users/test/repo"]
trust_level = "trusted"
`), 0o600))

	antigravityDirectory := filepath.Join(temporaryHome, ".gemini")
	require.NoError(t, os.MkdirAll(antigravityDirectory, 0o755))

	openCodeDirectory := filepath.Join(temporaryHome, ".config", "opencode")
	require.NoError(t, os.MkdirAll(openCodeDirectory, 0o755))

	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}
	lookPathNone := func(string) (string, error) {
		return "", errors.New("not on path")
	}

	binaryPath := filepath.Join(temporaryHome, "bin", "orchestra")
	installed, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		BinaryPath:        binaryPath,
		MailName:          "lead",
		LookupEnvironment: lookupEnvironment,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, installed, 4)

	inspected, err := localstate.InspectHarnessMCPConfigs(lookupEnvironment, lookPathNone)
	require.NoError(t, err)
	require.Len(t, inspected, 4)
	for _, entry := range inspected {
		require.True(t, entry.Configured, entry.Target)
		require.Equal(t, binaryPath, entry.Command, entry.Target)
		require.Equal(t, []string{"mcp", "--name", "lead"}, entry.Arguments, entry.Target)
	}

	updatedClaudeBytes, err := os.ReadFile(claudePath)
	require.NoError(t, err)
	require.Contains(t, string(updatedClaudeBytes), `"numStartups": 12`)
	require.Contains(t, string(updatedClaudeBytes), `"github"`)
	require.NotContains(t, string(updatedClaudeBytes), "stale-token")

	updatedCodexBytes, err := os.ReadFile(codexPath)
	require.NoError(t, err)
	updatedCodex := string(updatedCodexBytes)
	require.Contains(t, updatedCodex, `# User codex settings`)
	require.Contains(t, updatedCodex, `[mcp_servers.github]`)
	require.Contains(t, updatedCodex, `env_vars = ["ORCHESTRA_OBSERVER"]`)
	require.Contains(t, updatedCodex, `[projects."/Users/test/repo"]`)
	require.NotContains(t, updatedCodex, "stale-token")
	require.NotContains(t, updatedCodex, `[mcp_servers.orchestra.env]`)

	reinstalled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		BinaryPath:        binaryPath,
		MailName:          "lead",
		LookupEnvironment: lookupEnvironment,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	for _, entry := range reinstalled {
		require.Equal(t, "unchanged", entry.Action, entry.Target)
	}

	removed, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		LookupEnvironment: lookupEnvironment,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, removed, 4)
	for _, entry := range removed {
		require.Equal(t, "removed", entry.Action, entry.Target)
	}

	afterUninstall, err := localstate.InspectHarnessMCPConfigs(lookupEnvironment, lookPathNone)
	require.NoError(t, err)
	for _, entry := range afterUninstall {
		require.False(t, entry.Configured, entry.Target)
	}
}

func TestInstallCodexMCPConfig_PreservesExistingForwardedEnvironmentVariables(t *testing.T) {
	temporaryHome := t.TempDir()
	codexDirectory := filepath.Join(temporaryHome, ".codex")
	require.NoError(t, os.MkdirAll(codexDirectory, 0o755))
	codexPath := filepath.Join(codexDirectory, "config.toml")
	require.NoError(t, os.WriteFile(codexPath, []byte(`[mcp_servers.orchestra]
command = "orchestra"
args = ["mcp"]
env_vars = ["XDG_DATA_HOME", "ORCHESTRA_CONFIG"]
`), 0o600))

	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}
	lookPathNone := func(string) (string, error) {
		return "", errors.New("not on path")
	}

	binaryPath := filepath.Join(temporaryHome, "bin", "orchestra")
	installed, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex"},
		BinaryPath:        binaryPath,
		LookupEnvironment: lookupEnvironment,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, installed, 1)
	assert.Equal(t, "configured", installed[0].Action)

	updatedBytes, err := os.ReadFile(codexPath)
	require.NoError(t, err)
	assert.Contains(t, string(updatedBytes), `env_vars = ["XDG_DATA_HOME", "ORCHESTRA_CONFIG", "ORCHESTRA_OBSERVER"]`)

	reinstalled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex"},
		BinaryPath:        binaryPath,
		LookupEnvironment: lookupEnvironment,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, reinstalled, 1)
	assert.Equal(t, "unchanged", reinstalled[0].Action)
}

func TestResolveConnectionFilePath_XDGAndDisabledPaths(t *testing.T) {
	temporaryHome := t.TempDir()
	xdgDataHome := filepath.Join(t.TempDir(), "xdg-data")
	dataRoot := filepath.Join(t.TempDir(), "data-root")
	explicitFile := filepath.Join(t.TempDir(), "custom", "my-connection.json")

	// XDG_DATA_HOME overrides default ~/.local/share on all platforms.
	xdgPath := localstate.ResolveConnectionFilePath(lookupFromMap(map[string]string{
		"HOME":          temporaryHome,
		"XDG_DATA_HOME": xdgDataHome,
	}))
	assert.Equal(t, filepath.Join(xdgDataHome, "orchestra", "connection.json"), xdgPath)

	// ORCHESTRA_DATA_ROOT overrides XDG_DATA_HOME.
	dataRootPath := localstate.ResolveConnectionFilePath(lookupFromMap(map[string]string{
		"HOME":                temporaryHome,
		"XDG_DATA_HOME":       xdgDataHome,
		"ORCHESTRA_DATA_ROOT": dataRoot,
	}))
	assert.Equal(t, filepath.Join(dataRoot, "connection.json"), dataRootPath)

	// ORCHESTRA_CONNECTION_FILE overrides ORCHESTRA_DATA_ROOT and XDG_DATA_HOME.
	overridePath := localstate.ResolveConnectionFilePath(lookupFromMap(map[string]string{
		"HOME":                      temporaryHome,
		"XDG_DATA_HOME":             xdgDataHome,
		"ORCHESTRA_DATA_ROOT":       dataRoot,
		"ORCHESTRA_CONNECTION_FILE": explicitFile,
	}))
	assert.Equal(t, explicitFile, overridePath)

	for _, disabledValue := range []string{"", "none", "OFF", "false", "/dev/null", os.DevNull, "NUL"} {
		resolved := localstate.ResolveConnectionFilePath(lookupFromMap(map[string]string{
			"HOME":                      temporaryHome,
			"ORCHESTRA_CONNECTION_FILE": disabledValue,
		}))
		assert.Empty(t, resolved, "expected disabled value %q to return empty path", disabledValue)
		assert.True(t, localstate.IsDisabledConnectionFilePath(disabledValue))
		assert.Empty(t, localstate.SlaveConnectionFilePath(disabledValue))
	}

	assert.Equal(
		t,
		filepath.Join(xdgDataHome, "orchestra", "slave-connection.json"),
		localstate.SlaveConnectionFilePath(xdgPath),
	)
	assert.Equal(
		t,
		filepath.Join(filepath.Dir(explicitFile), "my-connection.json.slave.json"),
		localstate.SlaveConnectionFilePath(explicitFile),
	)
	clusterJSONPath := filepath.Join(t.TempDir(), "cluster.json")
	clusterBackupPath := filepath.Join(filepath.Dir(clusterJSONPath), "cluster.backup")
	assert.NotEqual(
		t,
		localstate.SlaveConnectionsDirectory(clusterJSONPath),
		localstate.SlaveConnectionsDirectory(clusterBackupPath),
		"filenames sharing a stem must have distinct slave directories",
	)
	assert.Equal(t, clusterJSONPath+".slaves", localstate.SlaveConnectionsDirectory(clusterJSONPath))
	assert.Equal(t, clusterBackupPath+".slaves", localstate.SlaveConnectionsDirectory(clusterBackupPath))
	assert.NotEqual(
		t,
		localstate.SlaveConnectionFilePath(clusterJSONPath),
		localstate.SlaveConnectionFilePath(clusterBackupPath),
	)
}

func TestNormalizeAndMatchEndpoints(t *testing.T) {
	matchCases := []struct {
		name     string
		first    string
		second   string
		expected bool
	}{
		{name: "http and ws with trailing slash", first: "http://100.77.10.50:8787", second: "ws://100.77.10.50:8787/", expected: true},
		{name: "https and wss uppercase host", first: "https://Master.Tailnet.ts.net:8443/", second: "wss://master.tailnet.ts.net:8443", expected: true},
		{name: "control-agent path does not match base URL in generic EndpointsMatch", first: "https://gateway.example.net/orchestra/", second: "wss://gateway.example.net/orchestra/control-agent", expected: false},
		{name: "http proxy path named orchestrator-client does not match root", first: "https://gateway.example.net/orchestrator-client", second: "https://gateway.example.net", expected: false},
		{name: "different proxy prefixes", first: "https://gateway.example.net/orchestra", second: "https://gateway.example.net/other", expected: false},
		{name: "implied http default port 80", first: "http://127.0.0.1", second: "http://127.0.0.1:80", expected: true},
		{name: "implied https default port 443", first: "https://example.com", second: "https://example.com:443", expected: true},
		{name: "implied ipv6 http default port 80", first: "http://[::1]", second: "http://[::1]:80", expected: true},
		{name: "implied ipv6 https default port 443", first: "https://[::1]", second: "wss://[::1]:443", expected: true},
		{name: "non-default port 443 on http does not match 80", first: "http://127.0.0.1", second: "http://127.0.0.1:443", expected: false},
		{name: "different hosts", first: "http://127.0.0.1:8787", second: "http://100.77.10.50:8787", expected: false},
		{name: "different ports", first: "http://127.0.0.1:8787", second: "http://127.0.0.1:9999", expected: false},
		{name: "empty endpoint", first: "", second: "http://127.0.0.1:8787", expected: false},
	}
	for _, testCase := range matchCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, localstate.EndpointsMatch(testCase.first, testCase.second))
		})
	}

	assert.Equal(t, "http://127.0.0.1", localstate.NormalizeEndpointURL("http://127.0.0.1:80/"))
	assert.Equal(t, "http://master.example:8787", localstate.NormalizeEndpointURL("http://master.example:8787?"))
	assert.Equal(t, "http://master.example:8787", localstate.NormalizeControlAgentBaseURL("http://master.example:8787/control-agent?"))
	assert.True(t, localstate.EndpointsMatch("http://master.example:8787?", "http://master.example:8787"))
	assert.Equal(t, "https://example.com", localstate.NormalizeEndpointURL("https://Example.COM:443/"))
	assert.Equal(t, "http://[::1]", localstate.NormalizeEndpointURL("http://[::1]:80"))
	assert.Equal(t, "http://[::1]:8787", localstate.NormalizeEndpointURL("http://[::1]:8787"))
	assert.Equal(t, "http://[fe80::1%25LAN0]:8787", localstate.NormalizeEndpointURL("http://[FE80::1%25LAN0]:8787"))
	assert.Equal(t, "http://[fe80::1%25LAN0]", localstate.NormalizeEndpointURL("http://[FE80::1%25LAN0]:80"))
	assert.True(t, localstate.EndpointsMatch("http://[FE80::1%25LAN0]:80", "http://[fe80::1%25LAN0]"))
	assert.False(t, localstate.EndpointsMatch("http://[fe80::1%25LAN0]:8787", "http://[fe80::1%25lan0]:8787"))
	assert.Equal(t, "https://gateway.example.net/orchestra", localstate.NormalizeEndpointURL("https://gateway.example.net/orchestra/"))
	assert.Equal(t, "https://gateway.example.net/team%2Fa", localstate.NormalizeEndpointURL("https://gateway.example.net/team%2Fa/"))
	assert.Equal(t, "https://gateway.example.net/team%2F", localstate.NormalizeEndpointURL("https://gateway.example.net/team%2F"))
	assert.Equal(t, "https://gateway.example.net/team%2F", localstate.NormalizeEndpointURL("https://gateway.example.net/team%2F/"))
	assert.False(t, localstate.EndpointsMatch("https://gateway.example.net/team%2Fa", "https://gateway.example.net/team/a"))
	assert.Equal(t, "https://gateway.example.net/orchestrator-client", localstate.NormalizeEndpointURL("https://gateway.example.net/orchestrator-client"))
	assert.Equal(t, "https://gateway.example.net/control-agent", localstate.NormalizeEndpointURL("https://gateway.example.net/control-agent/"))

	// Control-agent base normalization strips /control-agent only when the raw path literally ends with /control-agent
	// and preserves escaped path segments such as %2F.
	assert.Equal(t, "http://master.example:8787", localstate.NormalizeControlAgentBaseURL("http://master.example:8787/control-agent"))
	assert.Equal(t, "http://master.example:8787", localstate.NormalizeControlAgentBaseURL("ws://master.example:8787/control-agent"))
	assert.Equal(t, "http://master.example:8787/control-agent", localstate.NormalizeControlAgentBaseURL("ws://master.example:8787/control-agent/"))
	assert.Equal(t, "https://gateway.example.net/orchestra", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/orchestra/control-agent"))
	assert.Equal(t, "https://gateway.example.net/orchestra/control-agent", localstate.NormalizeControlAgentBaseURL("https://gateway.example.net/orchestra/control-agent/"))
	assert.Equal(t, "https://gateway.example.net/team%2Fa", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/team%2Fa/control-agent"))
	assert.Equal(t, "https://gateway.example.net/team%2F", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/team%2F/control-agent"))
	assert.NotEqual(t, "https://gateway.example.net/team/a", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/team%2Fa/control-agent"))
	assert.Equal(t, "https://gateway.example.net/team%2Fcontrol-agent", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/team%2Fcontrol-agent"))
	assert.Equal(t, "https://gateway.example.net/orchestrator-client", localstate.NormalizeControlAgentBaseURL("https://gateway.example.net/orchestrator-client"))
	assert.Equal(t, "https://gateway.example.net/orchestrator-client", localstate.NormalizeControlAgentBaseURL("wss://gateway.example.net/orchestrator-client/control-agent"))
}

func startFakeOrchestraHealthServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/healthz" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"service":"orchestra-master","protocolVersion":"1"}`))
	}))
	t.Cleanup(server.Close)
	return server
}

func TestWriteConnectionState_ResolvesRelativeTLSCACertToAbsolutePath(t *testing.T) {
	connectionPath := filepath.Join(t.TempDir(), "slave-connection.json")
	relativeCAPath := filepath.Join("certs", "custom-ca.pem")
	expectedAbsolutePath, err := filepath.Abs(relativeCAPath)
	require.NoError(t, err)

	require.NoError(t, localstate.WriteConnectionState(connectionPath, localstate.ConnectionState{
		Endpoint:  "https://100.77.10.50:8787",
		TLSCACert: relativeCAPath,
		Source:    localstate.ConnectionSourceSlave,
	}))

	loaded, found, err := localstate.ReadConnectionState(connectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, filepath.IsAbs(loaded.TLSCACert))
	assert.Equal(t, expectedAbsolutePath, loaded.TLSCACert)
}

func TestResolveActiveConnectionState_Precedence(t *testing.T) {
	baseDirectory := t.TempDir()
	masterConnectionPath := filepath.Join(baseDirectory, "connection.json")
	slaveConnectionPath := localstate.SlaveConnectionFilePath(masterConnectionPath)
	currentPID := os.Getpid()
	deadPID := 99999999

	// Neither file exists.
	_, _, found, err := localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	assert.False(t, found)

	// Disabled path returns not found without error.
	_, _, found, err = localstate.ResolveActiveConnectionState("/dev/null")
	require.NoError(t, err)
	assert.False(t, found)

	// Only slave-connection.json exists -> discovers slave's remote master.
	earlierTime := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339Nano)
	laterTime := time.Now().UTC().Format(time.RFC3339Nano)
	require.NoError(t, localstate.WriteConnectionState(slaveConnectionPath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.50:8787",
		AuthMode:  "tailscale",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceSlave,
		UpdatedAt: laterTime,
	}))

	active, activePath, found, err := localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, slaveConnectionPath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)
	assert.Equal(t, localstate.ConnectionSourceSlave, active.Source)

	// Live local master (alive PID AND healthy Orchestra /healthz) always wins over live slave, even with an older timestamp.
	localMasterServer := startFakeOrchestraHealthServer(t)
	localMasterEndpoint := localMasterServer.URL

	require.NoError(t, localstate.WriteConnectionState(masterConnectionPath, localstate.ConnectionState{
		Endpoint:  localMasterEndpoint,
		AuthMode:  "token",
		Token:     "local-master-token",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: earlierTime,
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, masterConnectionPath, activePath)
	assert.Equal(t, localMasterEndpoint, active.Endpoint)
	assert.Equal(t, "local-master-token", active.Token)
	assert.Equal(t, localstate.ConnectionSourceMaster, active.Source)

	// Recycled PID (PID is still alive in the OS, but the local master's port is closed) yields to live slave.
	localMasterServer.Close()
	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, slaveConnectionPath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)
	assert.Equal(t, localstate.ConnectionSourceSlave, active.Source)

	// Recycled PID + unrelated HTTP service listening on the stale master's port must ALSO yield to live slave.
	unrelatedHTTPServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"ok":true,"service":"unrelated-app"}`))
	}))
	defer unrelatedHTTPServer.Close()

	require.NoError(t, localstate.WriteConnectionState(masterConnectionPath, localstate.ConnectionState{
		Endpoint:  unrelatedHTTPServer.URL,
		AuthMode:  "token",
		Token:     "stale-unrelated-token",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: time.Now().UTC().Add(2 * time.Minute).Format(time.RFC3339Nano),
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, slaveConnectionPath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)
	assert.Equal(t, localstate.ConnectionSourceSlave, active.Source)

	// A local orchestra-relay (which does not serve master /api/status) must NOT mask a live slave's remote master.
	localRelayServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/healthz" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"service":"orchestra-relay","protocolVersion":"1"}`))
	}))
	defer localRelayServer.Close()

	require.NoError(t, localstate.WriteConnectionState(masterConnectionPath, localstate.ConnectionState{
		Endpoint:  localRelayServer.URL,
		AuthMode:  "token",
		Token:     "local-relay-token",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: time.Now().UTC().Add(3 * time.Minute).Format(time.RFC3339Nano),
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, slaveConnectionPath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)
	assert.Equal(t, localstate.ConnectionSourceSlave, active.Source)

	// Dead local master (non-running PID) yields to live slave, even if master timestamp is newer.
	require.NoError(t, localstate.WriteConnectionState(masterConnectionPath, localstate.ConnectionState{
		Endpoint:  "http://127.0.0.1:54321",
		AuthMode:  "token",
		Token:     "stale-local-token",
		ProcessID: deadPID,
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: time.Now().UTC().Add(1 * time.Minute).Format(time.RFC3339Nano),
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, slaveConnectionPath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)
	assert.Equal(t, localstate.ConnectionSourceSlave, active.Source)

	// If slave-connection.json is absent, master connection.json is still returned even when stopped.
	require.NoError(t, os.Remove(slaveConnectionPath))
	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, masterConnectionPath, activePath)
	assert.Equal(t, "http://127.0.0.1:54321", active.Endpoint)
}

func TestResolveActiveConnectionState_MultipleSlavesSelectsLiveOverStopped(t *testing.T) {
	baseDirectory := t.TempDir()
	masterConnectionPath := filepath.Join(baseDirectory, "connection.json")
	currentPID := os.Getpid()
	deadPID := 99999998

	earlierTime := time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339Nano)
	laterTime := time.Now().UTC().Format(time.RFC3339Nano)

	// Slave 1 is alive (started earlier).
	liveSlavePath, err := localstate.WriteSlaveConnectionState(masterConnectionPath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.50:8787",
		AuthMode:  "tailscale",
		ProcessID: currentPID,
		UpdatedAt: earlierTime,
	})
	require.NoError(t, err)
	require.Equal(t, localstate.SlaveProcessConnectionFilePath(masterConnectionPath, currentPID), liveSlavePath)

	// Slave 2 wrote a newer record and then stopped (dead PID).
	deadSlavePath := localstate.SlaveProcessConnectionFilePath(masterConnectionPath, deadPID)
	require.NoError(t, localstate.WriteConnectionState(deadSlavePath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.99:8787",
		AuthMode:  "tailscale",
		ProcessID: deadPID,
		Source:    localstate.ConnectionSourceSlave,
		UpdatedAt: laterTime,
	}))

	// Active discovery must select live Slave 1 rather than stopped Slave 2.
	active, activePath, found, err := localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, liveSlavePath, activePath)
	assert.Equal(t, "http://100.77.10.50:8787", active.Endpoint)

	// Recycled PID on a newer slave record pointing at a closed port must not displace
	// an older connected slave whose master endpoint is actually healthy.
	liveMasterServer := startFakeOrchestraHealthServer(t)
	liveMasterEndpoint := liveMasterServer.URL

	var listenConfig net.ListenConfig
	closedListener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedEndpoint := "http://" + closedListener.Addr().String()
	require.NoError(t, closedListener.Close())

	require.NoError(t, localstate.WriteConnectionState(liveSlavePath, localstate.ConnectionState{
		Endpoint:  liveMasterEndpoint,
		AuthMode:  "token",
		Token:     "connected-slave-token",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceSlave,
		UpdatedAt: earlierTime,
	}))
	recycledSlavePath := localstate.SlaveConnectionFilePath(masterConnectionPath)
	require.NoError(t, localstate.WriteConnectionState(recycledSlavePath, localstate.ConnectionState{
		Endpoint:  closedEndpoint,
		AuthMode:  "token",
		Token:     "recycled-slave-token",
		ProcessID: currentPID,
		Source:    localstate.ConnectionSourceSlave,
		UpdatedAt: time.Now().UTC().Add(1 * time.Minute).Format(time.RFC3339Nano),
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionState(masterConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, liveSlavePath, activePath)
	assert.Equal(t, liveMasterEndpoint, active.Endpoint)
	assert.Equal(t, "connected-slave-token", active.Token)
	require.NoError(t, os.Remove(recycledSlavePath))

	// Clean removal of Slave 1 also prunes dead Slave 2.
	require.NoError(t, localstate.RemoveSlaveConnectionState(masterConnectionPath, currentPID))
	_, liveStatErr := os.Stat(liveSlavePath)
	require.ErrorIs(t, liveStatErr, os.ErrNotExist)
	_, deadStatErr := os.Stat(deadSlavePath)
	require.ErrorIs(t, deadStatErr, os.ErrNotExist)
}

func TestResolveActiveConnectionStateWithFallback_XDGUpgradeCompatibility(t *testing.T) {
	homeDirectory := t.TempDir()
	xdgDataHome := filepath.Join(t.TempDir(), "xdg-data")

	lookupXDG := lookupFromMap(map[string]string{
		"HOME":          homeDirectory,
		"XDG_DATA_HOME": xdgDataHome,
	})
	xdgConnectionPath := localstate.ResolveConnectionFilePath(lookupXDG)
	legacyConnectionPath := localstate.ResolveLegacyHomeConnectionFilePath(lookupXDG)
	require.Equal(t, filepath.Join(xdgDataHome, "orchestra", "connection.json"), xdgConnectionPath)
	require.Equal(t, filepath.Join(homeDirectory, ".local", "share", "orchestra", "connection.json"), legacyConnectionPath)

	// Explicit ORCHESTRA_CONNECTION_FILE or ORCHESTRA_DATA_ROOT disables legacy fallback.
	assert.Empty(t, localstate.ResolveLegacyHomeConnectionFilePath(lookupFromMap(map[string]string{
		"HOME":                      homeDirectory,
		"XDG_DATA_HOME":             xdgDataHome,
		"ORCHESTRA_CONNECTION_FILE": filepath.Join(t.TempDir(), "custom.json"),
	})))
	assert.Empty(t, localstate.ResolveLegacyHomeConnectionFilePath(lookupFromMap(map[string]string{
		"HOME":                homeDirectory,
		"XDG_DATA_HOME":       xdgDataHome,
		"ORCHESTRA_DATA_ROOT": filepath.Join(t.TempDir(), "data-root"),
	})))

	// A base-version live master wrote to ~/.local/share/orchestra/connection.json.
	legacyServer := startFakeOrchestraHealthServer(t)
	legacyEndpoint := legacyServer.URL

	require.NoError(t, localstate.WriteConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint,
		AuthMode:  "token",
		Token:     "legacy-master-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	// Upgraded CLI with XDG_DATA_HOME set discovers the live base-version master.
	active, activePath, found, err := localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, activePath)
	assert.Equal(t, legacyEndpoint, active.Endpoint)
	assert.Equal(t, "legacy-master-token", active.Token)

	// Even when a live XDG slave record exists, a live legacy local master still takes precedence.
	_, err = localstate.WriteSlaveConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.50:8787",
		AuthMode:  "tailscale",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	active, activePath, found, err = localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, activePath)
	assert.Equal(t, legacyEndpoint, active.Endpoint)
	assert.Equal(t, "legacy-master-token", active.Token)

	// Once a live master exists under XDG_DATA_HOME, it takes precedence over the legacy file.
	xdgServer := startFakeOrchestraHealthServer(t)
	xdgEndpoint := xdgServer.URL

	require.NoError(t, localstate.WriteConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  xdgEndpoint,
		AuthMode:  "token",
		Token:     "xdg-master-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, xdgConnectionPath, activePath)
	assert.Equal(t, xdgEndpoint, active.Endpoint)
	assert.Equal(t, "xdg-master-token", active.Token)

	// Even with NO slave running, a recycled PID on a closed primary XDG master falls through to a live legacy master.
	require.NoError(t, localstate.RemoveSlaveConnectionState(xdgConnectionPath, os.Getpid()))
	xdgServer.Close()

	active, activePath, found, err = localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, activePath)
	assert.Equal(t, legacyEndpoint, active.Endpoint)
	assert.Equal(t, "legacy-master-token", active.Token)

	// A single recycled-PID XDG slave pointing at a closed port yields to a reachable legacy slave.
	require.NoError(t, os.Remove(xdgConnectionPath))
	require.NoError(t, os.Remove(legacyConnectionPath))

	_, err = localstate.WriteSlaveConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  xdgEndpoint, // already closed above
		AuthMode:  "token",
		Token:     "closed-xdg-slave-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)
	legacySlavePath, err := localstate.WriteSlaveConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint, // still listening above
		AuthMode:  "token",
		Token:     "reachable-legacy-slave-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	active, activePath, found, err = localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacySlavePath, activePath)
	assert.Equal(t, legacyEndpoint, active.Endpoint)
	assert.Equal(t, "reachable-legacy-slave-token", active.Token)

	// FindMatchingConnectionState prefers a live legacy master with a rotated token over a dead-PID XDG master
	// at the exact same endpoint.
	require.NoError(t, localstate.WriteConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint,
		AuthMode:  "token",
		Token:     "stale-dead-xdg-token",
		ProcessID: 99999995,
		Source:    localstate.ConnectionSourceMaster,
	}))
	require.NoError(t, localstate.WriteConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint,
		AuthMode:  "token",
		Token:     "live-rotated-legacy-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	matched, matchedPath, found, err := localstate.FindMatchingConnectionState(xdgConnectionPath, legacyConnectionPath, legacyEndpoint)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, matchedPath)
	assert.Equal(t, "live-rotated-legacy-token", matched.Token)

	// Even when the stale XDG record has a recycled (alive) PID at the same endpoint, a newer live legacy master
	// with a rotated token wins in both ResolveActiveConnectionStateWithFallback and FindMatchingConnectionState.
	olderTime := time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339Nano)
	newerTime := time.Now().UTC().Format(time.RFC3339Nano)
	require.NoError(t, localstate.WriteConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint,
		AuthMode:  "token",
		Token:     "older-recycled-pid-xdg-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: olderTime,
	}))
	require.NoError(t, localstate.WriteConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  legacyEndpoint,
		AuthMode:  "token",
		Token:     "newer-rotated-legacy-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: newerTime,
	}))

	active, activePath, found, err = localstate.ResolveActiveConnectionStateWithFallback(xdgConnectionPath, legacyConnectionPath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, activePath)
	assert.Equal(t, "newer-rotated-legacy-token", active.Token)

	matched, matchedPath, found, err = localstate.FindMatchingConnectionState(xdgConnectionPath, legacyConnectionPath, legacyEndpoint)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, legacyConnectionPath, matchedPath)
	assert.Equal(t, "newer-rotated-legacy-token", matched.Token)
}
