package cli

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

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
