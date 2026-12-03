// Package localstate manages local machine discovery state (connection.json),
// persisted master bearer tokens, and zero-secret MCP configuration across
// local coding agent harnesses.
package localstate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	ConnectionSourceMaster = "master"
	ConnectionSourceSlave  = "slave"

	localMasterDialTimeout = 200 * time.Millisecond
)

type ConnectionState struct {
	Endpoint      string `json:"endpoint"`
	AuthMode      string `json:"authMode,omitempty"`
	Token         string `json:"token,omitempty"`
	TLSCACert     string `json:"tlsCaCert,omitempty"`
	TLSInsecure   bool   `json:"tlsInsecure,omitempty"`
	DataDirectory string `json:"dataDir,omitempty"`
	ProcessID     int    `json:"pid,omitempty"`
	Source        string `json:"source,omitempty"`
	UpdatedAt     string `json:"updatedAt"`
}

func IsDisabledConnectionFilePath(value string) bool {
	trimmed := strings.TrimSpace(value)
	return trimmed == "" ||
		strings.EqualFold(trimmed, "none") ||
		strings.EqualFold(trimmed, "off") ||
		strings.EqualFold(trimmed, "false") ||
		trimmed == os.DevNull ||
		strings.EqualFold(trimmed, "/dev/null") ||
		strings.EqualFold(trimmed, "nul")
}

// ResolveConnectionFilePath returns the local connection discovery file path.
// When a custom lookupEnvironment omits HOME, USERPROFILE, XDG_DATA_HOME,
// ORCHESTRA_DATA_ROOT, and ORCHESTRA_CONNECTION_FILE (such as isolated unit tests),
// it returns "" so tests never read or modify the operator's real home directory.
func ResolveConnectionFilePath(lookupEnvironment func(string) (string, bool)) string {
	useOSFallback := lookupEnvironment == nil
	if lookupEnvironment == nil {
		lookupEnvironment = os.LookupEnv
	}

	homeDirectory := resolveHomeDirectory(lookupEnvironment, useOSFallback)

	if explicitPath, found := lookupEnvironment("ORCHESTRA_CONNECTION_FILE"); found {
		if IsDisabledConnectionFilePath(explicitPath) {
			return ""
		}
		return expandHomePrefix(strings.TrimSpace(explicitPath), homeDirectory)
	}

	if dataRoot, found := lookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(dataRoot), homeDirectory), "connection.json")
	}

	if xdgDataHome, found := lookupEnvironment("XDG_DATA_HOME"); found && strings.TrimSpace(xdgDataHome) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(xdgDataHome), homeDirectory), "orchestra", "connection.json")
	}

	if homeDirectory == "" {
		return ""
	}
	return filepath.Join(homeDirectory, ".local", "share", "orchestra", "connection.json")
}

// SlaveConnectionFilePath returns the companion discovery file path written by
// a connected `orchestra slave` daemon without clobbering the local master's
// connection.json file.
func SlaveConnectionFilePath(connectionFilePath string) string {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ""
	}
	trimmed := strings.TrimSpace(connectionFilePath)
	directory := filepath.Dir(trimmed)
	baseName := filepath.Base(trimmed)
	if strings.EqualFold(baseName, "connection.json") {
		return filepath.Join(directory, "slave-connection.json")
	}
	extension := filepath.Ext(baseName)
	if extension == "" {
		return filepath.Join(directory, baseName+".slave.json")
	}
	stem := strings.TrimSuffix(baseName, extension)
	return filepath.Join(directory, stem+".slave"+extension)
}

// NormalizeEndpointURL converts an HTTP or WebSocket Orchestra endpoint into a
// canonical http(s)://host[:port][/prefix] URL, preserving reverse-proxy path
// prefixes while trimming trailing slashes, control WebSocket leaf suffixes,
// query strings, and fragments.
func NormalizeEndpointURL(rawEndpoint string) string {
	trimmed := strings.TrimSpace(rawEndpoint)
	if trimmed == "" {
		return ""
	}
	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		candidate = "http://" + candidate
	}
	parsed, err := url.Parse(candidate)
	if err != nil || parsed.Host == "" {
		return strings.TrimRight(trimmed, "/")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "ws", "http":
		parsed.Scheme = "http"
	case "wss", "https":
		parsed.Scheme = "https"
	default:
		parsed.Scheme = strings.ToLower(parsed.Scheme)
	}
	parsed.Host = strings.ToLower(parsed.Host)
	cleanPath := strings.TrimRight(parsed.Path, "/")
	for _, leafSuffix := range []string{"/control-agent", "/orchestrator-client"} {
		if prefix, found := strings.CutSuffix(cleanPath, leafSuffix); found {
			cleanPath = strings.TrimRight(prefix, "/")
			break
		}
	}
	parsed.Path = cleanPath
	parsed.RawPath = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return strings.TrimRight(parsed.String(), "/")
}

// EndpointsMatch reports whether two Orchestra endpoints refer to the same
// master scheme and host:port after normalizing HTTP/WebSocket schemes.
func EndpointsMatch(firstEndpoint string, secondEndpoint string) bool {
	normalizedFirst := NormalizeEndpointURL(firstEndpoint)
	normalizedSecond := NormalizeEndpointURL(secondEndpoint)
	return normalizedFirst != "" && normalizedFirst == normalizedSecond
}

func WriteConnectionState(filePath string, state ConnectionState) error {
	if IsDisabledConnectionFilePath(filePath) {
		return nil
	}
	trimmedPath := strings.TrimSpace(filePath)
	if trimmedCA := strings.TrimSpace(state.TLSCACert); trimmedCA != "" {
		if !filepath.IsAbs(trimmedCA) {
			if absoluteCA, absErr := filepath.Abs(trimmedCA); absErr == nil {
				trimmedCA = absoluteCA
			}
		}
		state.TLSCACert = trimmedCA
	}
	if state.UpdatedAt == "" {
		state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	encodedBytes, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode connection state: %w", err)
	}
	encodedBytes = append(encodedBytes, '\n')
	return writePrivateFileAtomically(trimmedPath, encodedBytes)
}

func ReadConnectionState(filePath string) (ConnectionState, bool, error) {
	if IsDisabledConnectionFilePath(filePath) {
		return ConnectionState{}, false, nil
	}
	trimmedPath := strings.TrimSpace(filePath)
	rawBytes, err := os.ReadFile(trimmedPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ConnectionState{}, false, nil
		}
		return ConnectionState{}, false, fmt.Errorf("read connection state %s: %w", trimmedPath, err)
	}
	var state ConnectionState
	if unmarshalErr := json.Unmarshal(rawBytes, &state); unmarshalErr != nil {
		return ConnectionState{}, false, fmt.Errorf("parse connection state %s: %w", trimmedPath, unmarshalErr)
	}
	state.Endpoint = strings.TrimSpace(state.Endpoint)
	state.AuthMode = strings.ToLower(strings.TrimSpace(state.AuthMode))
	state.Token = strings.TrimSpace(state.Token)
	state.TLSCACert = strings.TrimSpace(state.TLSCACert)
	state.Source = strings.ToLower(strings.TrimSpace(state.Source))
	if state.Endpoint == "" && state.Token == "" {
		return ConnectionState{}, false, nil
	}
	return state, true, nil
}

// ResolveActiveConnectionState selects the active local discovery state between
// the local master file (connection.json) and the companion slave discovery file
// (slave-connection.json). A live local master always takes precedence over a
// slave-advertised remote master; when no live local master is running, an active
// slave's master endpoint is returned instead.
func ResolveActiveConnectionState(connectionFilePath string) (ConnectionState, string, bool, error) {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ConnectionState{}, "", false, nil
	}

	trimmedMasterPath := strings.TrimSpace(connectionFilePath)
	masterState, hasMaster, masterErr := ReadConnectionState(trimmedMasterPath)
	if hasMaster && masterState.Source == "" {
		masterState.Source = ConnectionSourceMaster
	}

	slavePath := SlaveConnectionFilePath(trimmedMasterPath)
	slaveState, hasSlave, slaveErr := ReadConnectionState(slavePath)
	if hasSlave && slaveState.Source == "" {
		slaveState.Source = ConnectionSourceSlave
	}

	if !hasMaster && !hasSlave {
		if masterErr != nil {
			return ConnectionState{}, "", false, masterErr
		}
		return ConnectionState{}, "", false, slaveErr
	}
	if hasMaster && !hasSlave {
		return masterState, trimmedMasterPath, true, nil
	}
	if !hasMaster && hasSlave {
		return slaveState, slavePath, true, nil
	}

	masterAlive := masterState.ProcessID > 0 && IsProcessAlive(masterState.ProcessID)
	slaveAlive := slaveState.ProcessID > 0 && IsProcessAlive(slaveState.ProcessID)

	if masterAlive {
		if !slaveAlive || isEndpointTCPReachable(masterState.Endpoint, localMasterDialTimeout) {
			return masterState, trimmedMasterPath, true, nil
		}
		return slaveState, slavePath, true, nil
	}
	if slaveAlive {
		if masterState.ProcessID > 0 {
			return slaveState, slavePath, true, nil
		}
		if !parseStateTimestamp(masterState.UpdatedAt).After(parseStateTimestamp(slaveState.UpdatedAt)) {
			return slaveState, slavePath, true, nil
		}
		return masterState, trimmedMasterPath, true, nil
	}

	if parseStateTimestamp(slaveState.UpdatedAt).After(parseStateTimestamp(masterState.UpdatedAt)) {
		return slaveState, slavePath, true, nil
	}
	return masterState, trimmedMasterPath, true, nil
}

func isEndpointTCPReachable(rawEndpoint string, timeout time.Duration) bool {
	normalized := NormalizeEndpointURL(rawEndpoint)
	if normalized == "" {
		return false
	}
	parsed, err := url.Parse(normalized)
	if err != nil || parsed.Host == "" {
		return false
	}
	address := parsed.Host
	if _, _, splitErr := net.SplitHostPort(address); splitErr != nil {
		defaultPort := "80"
		if strings.EqualFold(parsed.Scheme, "https") {
			defaultPort = "443"
		}
		address = net.JoinHostPort(parsed.Hostname(), defaultPort)
	}
	dialContext, cancelDial := context.WithTimeout(context.Background(), timeout)
	defer cancelDial()
	dialer := &net.Dialer{Timeout: timeout}
	connection, dialErr := dialer.DialContext(dialContext, "tcp", address)
	if dialErr != nil {
		return false
	}
	_ = connection.Close()
	return true
}

func parseStateTimestamp(raw string) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return time.Time{}
	}
	return parsed
}

// EnsureMasterToken returns an explicit token when provided (seeding <dataDir>/token
// if not yet present), or loads/generates a persistent 256-bit hex bearer token
// stored with 0600 permissions at <dataDir>/token.
func EnsureMasterToken(dataDirectory string, explicitToken string) (string, string, bool, error) {
	trimmedExplicit := strings.TrimSpace(explicitToken)
	trimmedDirectory := strings.TrimSpace(dataDirectory)

	if trimmedDirectory == "" {
		if trimmedExplicit != "" {
			return trimmedExplicit, "", false, nil
		}
		generatedToken, err := generateRandomHexToken()
		if err != nil {
			return "", "", false, err
		}
		return generatedToken, "", true, nil
	}

	tokenPath := filepath.Join(trimmedDirectory, "token")
	if trimmedExplicit != "" {
		if _, statErr := os.Stat(tokenPath); errors.Is(statErr, os.ErrNotExist) {
			_ = writePrivateFileAtomically(tokenPath, []byte(trimmedExplicit+"\n"))
		}
		return trimmedExplicit, tokenPath, false, nil
	}

	existingBytes, readErr := os.ReadFile(tokenPath)
	if readErr == nil {
		persisted := strings.TrimSpace(string(existingBytes))
		if persisted != "" {
			_ = os.Chmod(tokenPath, 0o600)
			return persisted, tokenPath, false, nil
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return "", tokenPath, false, fmt.Errorf("read master token %s: %w", tokenPath, readErr)
	}

	generatedToken, generateErr := generateRandomHexToken()
	if generateErr != nil {
		return "", tokenPath, false, generateErr
	}
	if writeErr := writePrivateFileAtomically(tokenPath, []byte(generatedToken+"\n")); writeErr != nil {
		return "", tokenPath, false, fmt.Errorf("persist master token %s: %w", tokenPath, writeErr)
	}
	return generatedToken, tokenPath, true, nil
}

// LocalDialEndpoint computes a dialable URL on the local machine for a bound
// net.Listener address, mapping wildcard binds (0.0.0.0 / ::) to 127.0.0.1 while
// preserving interface-specific binds such as a Tailscale IPv4 address.
func LocalDialEndpoint(scheme string, boundAddress string) string {
	cleanScheme := strings.TrimSpace(scheme)
	if cleanScheme == "" {
		cleanScheme = "http"
	}
	host, port, splitErr := net.SplitHostPort(strings.TrimSpace(boundAddress))
	if splitErr != nil {
		return cleanScheme + "://" + strings.TrimSpace(boundAddress)
	}
	parsedIP := net.ParseIP(host)
	if host == "" || (parsedIP != nil && parsedIP.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return cleanScheme + "://" + net.JoinHostPort(host, port)
}

func generateRandomHexToken() (string, error) {
	var randomBytes [32]byte
	if _, err := rand.Read(randomBytes[:]); err != nil {
		return "", fmt.Errorf("generate random bearer token: %w", err)
	}
	return hex.EncodeToString(randomBytes[:]), nil
}

func writePrivateFileAtomically(filePath string, content []byte) error {
	parentDirectory := filepath.Dir(filePath)
	if err := os.MkdirAll(parentDirectory, 0o700); err != nil {
		return err
	}
	temporaryFile, err := os.CreateTemp(parentDirectory, ".orchestra-tmp-*")
	if err != nil {
		return err
	}
	temporaryPath := temporaryFile.Name()
	cleanupTemporary := true
	defer func() {
		if cleanupTemporary {
			_ = os.Remove(temporaryPath)
		}
	}()

	if chmodErr := temporaryFile.Chmod(0o600); chmodErr != nil {
		_ = temporaryFile.Close()
		return chmodErr
	}
	if _, writeErr := temporaryFile.Write(content); writeErr != nil {
		_ = temporaryFile.Close()
		return writeErr
	}
	if syncErr := temporaryFile.Sync(); syncErr != nil {
		_ = temporaryFile.Close()
		return syncErr
	}
	if closeErr := temporaryFile.Close(); closeErr != nil {
		return closeErr
	}
	if renameErr := os.Rename(temporaryPath, filePath); renameErr != nil {
		return renameErr
	}
	cleanupTemporary = false
	return nil
}

func resolveHomeDirectory(lookupEnvironment func(string) (string, bool), allowOSFallback bool) string {
	for _, variableName := range []string{"HOME", "USERPROFILE"} {
		if value, found := lookupEnvironment(variableName); found && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	if allowOSFallback {
		if homeDirectory, err := os.UserHomeDir(); err == nil {
			return strings.TrimSpace(homeDirectory)
		}
	}
	return ""
}

func expandHomePrefix(rawPath string, homeDirectory string) string {
	if homeDirectory == "" {
		return rawPath
	}
	if rawPath == "~" {
		return homeDirectory
	}
	if strings.HasPrefix(rawPath, "~/") || strings.HasPrefix(rawPath, `~\`) {
		return filepath.Join(homeDirectory, rawPath[2:])
	}
	return rawPath
}
