package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

const (
	harnessInputMaxBytes   = 1024 * 1024
	bridgeResponseMaxBytes = 64 * 1024
	bridgeRequestTimeout   = 1500 * time.Millisecond
)

func isValidLoopbackAddress(rawAddress string) bool {
	host, portText, err := net.SplitHostPort(strings.TrimSpace(rawAddress))
	if err != nil {
		return false
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// postToBridge sends request to one endpoint of the bridge described
// by record and decodes a successful reply into response.
func postToBridge(
	operationContext context.Context,
	record localstate.BridgeRecord,
	endpointPath string,
	request any,
	response any,
) bool {
	if !isValidLoopbackAddress(record.Address) {
		return false
	}
	encodedRequest, err := json.Marshal(request)
	if err != nil {
		return false
	}

	callContext, cancel := context.WithTimeout(operationContext, bridgeRequestTimeout)
	defer cancel()

	endpointURL := "http://" + strings.TrimSpace(record.Address) + endpointPath
	httpRequest, err := http.NewRequestWithContext(callContext, http.MethodPost, endpointURL, bytes.NewReader(encodedRequest))
	if err != nil {
		return false
	}
	httpRequest.Header.Set("Authorization", "Bearer "+record.Token)
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/json")

	// Never send loopback IPC requests or bearer tokens through environment proxies or redirects.
	httpClient := &http.Client{
		Timeout: bridgeRequestTimeout,
		Transport: &http.Transport{
			Proxy:             nil,
			DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	httpResponse, err := httpClient.Do(httpRequest)
	if err != nil {
		return false
	}
	defer httpResponse.Body.Close()
	if httpResponse.StatusCode != http.StatusOK {
		return false
	}

	responseBytes, readErr := io.ReadAll(io.LimitReader(httpResponse.Body, bridgeResponseMaxBytes+1))
	if readErr != nil || len(responseBytes) > bridgeResponseMaxBytes {
		return false
	}
	return json.Unmarshal(responseBytes, response) == nil
}
