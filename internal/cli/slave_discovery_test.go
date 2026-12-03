package cli

import (
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/slave"
	"github.com/cafecito-games/Orchestra/internal/tailscaleauth"
)

func TestApplyDiscoveredMaster_ClearsStaleTokenAndTLSOnEndpointSwitch(t *testing.T) {
	// Stale XDG discovery loaded Master A's token and insecure TLS client without explicit flags.
	configuration := slave.Configuration{
		ControlEndpoint: "https://127.0.0.1:9999",
		AuthMode:        tailscaleauth.AuthModeToken,
		Token:           "master-a-secret-token",
		TokenExplicit:   false,
		TLSCACert:       "/tmp/master-a-ca.pem",
		TLSInsecure:     true,
		TLSExplicit:     false,
		HTTPClient:      &http.Client{},
	}

	// Tailscale discovery switches to a different token-authenticated Master B.
	applyDiscoveredMaster(&configuration, tailscaleauth.DiscoveredMaster{
		Endpoint: "http://100.77.10.50:8787",
		AuthMode: tailscaleauth.AuthModeToken,
	})

	assert.Equal(t, "http://100.77.10.50:8787", configuration.ControlEndpoint)
	assert.Equal(t, tailscaleauth.AuthModeToken, configuration.AuthMode)
	assert.Empty(t, configuration.Token, "must clear Master A's discovered token before dialing Master B")
	assert.Empty(t, configuration.TLSCACert)
	assert.False(t, configuration.TLSInsecure)
	assert.Nil(t, configuration.HTTPClient)

	// Explicit token and TLS settings are preserved across endpoint discovery.
	explicitClient := &http.Client{}
	explicitConfiguration := slave.Configuration{
		ControlEndpoint: "https://127.0.0.1:9999",
		Token:           "explicit-shared-token",
		TokenExplicit:   true,
		TLSCACert:       "/tmp/explicit-ca.pem",
		TLSExplicit:     true,
		HTTPClient:      explicitClient,
	}

	applyDiscoveredMaster(&explicitConfiguration, tailscaleauth.DiscoveredMaster{
		Endpoint: "https://100.77.10.50:8787",
		AuthMode: tailscaleauth.AuthModeToken,
	})

	assert.Equal(t, "https://100.77.10.50:8787", explicitConfiguration.ControlEndpoint)
	assert.Equal(t, "explicit-shared-token", explicitConfiguration.Token)
	assert.Equal(t, "/tmp/explicit-ca.pem", explicitConfiguration.TLSCACert)
	assert.Equal(t, explicitClient, explicitConfiguration.HTTPClient)
}

func TestOperatorConnection_CachesResolvedTargetAcrossSubsequentCalls(t *testing.T) {
	homeDirectory := t.TempDir()
	xdgDataHome := filepath.Join(t.TempDir(), "xdg-data")
	lookupEnvironment := func(name string) (string, bool) {
		switch name {
		case "HOME":
			return homeDirectory, true
		case "XDG_DATA_HOME":
			return xdgDataHome, true
		default:
			return "", false
		}
	}

	connectionFilePath := localstate.ResolveConnectionFilePath(lookupEnvironment)
	_, err := localstate.WriteSlaveConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.50:8787",
		AuthMode:  "token",
		Token:     "master-a-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	flagSet := flag.NewFlagSet("orchestra task run", flag.ContinueOnError)
	connection := registerOperatorFlags(flagSet, lookupEnvironment)
	require.NoError(t, flagSet.Parse(nil))

	firstEndpoint, firstToken, _, _, err := connection.resolvedTarget()
	require.NoError(t, err)
	assert.Equal(t, "http://100.77.10.50:8787", firstEndpoint)
	assert.Equal(t, "master-a-token", firstToken)

	// Start a healthy local Master B and publish it to connection.json while the CLI invocation is in flight.
	masterBServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/healthz" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"service":"orchestra-master","protocolVersion":"1"}`))
	}))
	defer masterBServer.Close()

	require.NoError(t, localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:  masterBServer.URL,
		AuthMode:  "token",
		Token:     "master-b-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	// Concurrent subsequent calls (such as task run renewal + settlement) MUST remain pinned to Master A.
	type resolvedOutcome struct {
		endpoint string
		token    string
		err      error
	}
	outcomes := make([]resolvedOutcome, 8)
	var waitGroup sync.WaitGroup
	for index := range outcomes {
		waitGroup.Go(func() {
			endpoint, token, _, _, resolveErr := connection.resolvedTarget()
			outcomes[index] = resolvedOutcome{
				endpoint: endpoint,
				token:    token,
				err:      resolveErr,
			}
		})
	}
	waitGroup.Wait()
	for _, outcome := range outcomes {
		require.NoError(t, outcome.err)
		assert.Equal(t, "http://100.77.10.50:8787", outcome.endpoint)
		assert.Equal(t, "master-a-token", outcome.token)
	}
}

func TestTryResolveLocalMaster_PrefersLiveLegacyMasterOverDeadXDGRecordAtSameEndpoint(t *testing.T) {
	healthServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/healthz" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"service":"orchestra-master","protocolVersion":"1"}`))
	}))
	defer healthServer.Close()

	baseDirectory := t.TempDir()
	xdgConnectionPath := filepath.Join(baseDirectory, "xdg", "connection.json")
	legacyConnectionPath := filepath.Join(baseDirectory, "legacy", "connection.json")

	// Stopped XDG record holds an old token for the same endpoint.
	require.NoError(t, localstate.WriteConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  healthServer.URL,
		AuthMode:  "token",
		Token:     "old-stopped-xdg-token",
		ProcessID: 99999994,
		Source:    localstate.ConnectionSourceMaster,
	}))
	// Live legacy master holds the rotated token for the same endpoint.
	require.NoError(t, localstate.WriteConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  healthServer.URL,
		AuthMode:  "token",
		Token:     "rotated-live-legacy-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	configuration := slave.Configuration{
		ConnectionFilePath:       xdgConnectionPath,
		LegacyConnectionFilePath: legacyConnectionPath,
	}
	logger := activitylog.New(activitylog.Options{
		Writer: io.Discard,
		Level:  activitylog.LevelQuiet,
	})

	resolved := tryResolveLocalMaster(t.Context(), &configuration, logger)
	require.True(t, resolved)
	assert.Equal(t, healthServer.URL, configuration.ControlEndpoint)
	assert.Equal(t, "rotated-live-legacy-token", configuration.Token)

	// Even when the stale XDG record has a recycled (alive) PID at the same endpoint, the newer live legacy record wins.
	require.NoError(t, localstate.WriteConnectionState(xdgConnectionPath, localstate.ConnectionState{
		Endpoint:  healthServer.URL,
		AuthMode:  "token",
		Token:     "older-recycled-xdg-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339Nano),
	}))
	require.NoError(t, localstate.WriteConnectionState(legacyConnectionPath, localstate.ConnectionState{
		Endpoint:  healthServer.URL,
		AuthMode:  "token",
		Token:     "newer-rotated-legacy-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
		UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}))

	recycledConfig := slave.Configuration{
		ConnectionFilePath:       xdgConnectionPath,
		LegacyConnectionFilePath: legacyConnectionPath,
	}
	resolved = tryResolveLocalMaster(t.Context(), &recycledConfig, logger)
	require.True(t, resolved)
	assert.Equal(t, healthServer.URL, recycledConfig.ControlEndpoint)
	assert.Equal(t, "newer-rotated-legacy-token", recycledConfig.Token)
}
