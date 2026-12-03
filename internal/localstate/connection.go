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
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/protocol"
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

// ResolveLegacyHomeConnectionFilePath returns the legacy
// $HOME/.local/share/orchestra/connection.json path when XDG_DATA_HOME is set
// without an explicit ORCHESTRA_CONNECTION_FILE or ORCHESTRA_DATA_ROOT override.
// This allows upgraded CLIs and MCP bridges to discover a still-running
// base-version master that wrote to ~/.local/share/orchestra/connection.json.
func ResolveLegacyHomeConnectionFilePath(lookupEnvironment func(string) (string, bool)) string {
	useOSFallback := lookupEnvironment == nil
	if lookupEnvironment == nil {
		lookupEnvironment = os.LookupEnv
	}
	if _, found := lookupEnvironment("ORCHESTRA_CONNECTION_FILE"); found {
		return ""
	}
	if dataRoot, found := lookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return ""
	}
	xdgDataHome, hasXDGDataHome := lookupEnvironment("XDG_DATA_HOME")
	if !hasXDGDataHome || strings.TrimSpace(xdgDataHome) == "" {
		return ""
	}
	homeDirectory := resolveHomeDirectory(lookupEnvironment, useOSFallback)
	if homeDirectory == "" {
		return ""
	}
	xdgPath := filepath.Join(expandHomePrefix(strings.TrimSpace(xdgDataHome), homeDirectory), "orchestra", "connection.json")
	legacyPath := filepath.Join(homeDirectory, ".local", "share", "orchestra", "connection.json")
	if filepath.Clean(xdgPath) == filepath.Clean(legacyPath) {
		return ""
	}
	return legacyPath
}

// SlaveConnectionFilePath returns the legacy single-file companion discovery
// path alongside connection.json.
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
	return filepath.Join(directory, baseName+".slave.json")
}

// SlaveConnectionsDirectory returns the per-process slave discovery directory
// derived from the full base name of connectionFilePath so filenames sharing a
// stem (such as cluster.json and cluster.backup) never collide.
func SlaveConnectionsDirectory(connectionFilePath string) string {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ""
	}
	trimmed := strings.TrimSpace(connectionFilePath)
	directory := filepath.Dir(trimmed)
	baseName := filepath.Base(trimmed)
	return filepath.Join(directory, baseName+".slaves")
}

// SlaveProcessConnectionFilePath returns the per-process slave discovery record
// path (<dir>/slaves/slave-<pid>.json) for the given process identifier.
func SlaveProcessConnectionFilePath(connectionFilePath string, processID int) string {
	if processID <= 0 {
		return ""
	}
	slavesDirectory := SlaveConnectionsDirectory(connectionFilePath)
	if slavesDirectory == "" {
		return ""
	}
	return filepath.Join(slavesDirectory, fmt.Sprintf("slave-%d.json", processID))
}

// WriteSlaveConnectionState persists a per-process slave discovery record and
// prunes stale dead-PID sibling records in the same slave discovery directory.
func WriteSlaveConnectionState(connectionFilePath string, state ConnectionState) (string, error) {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return "", nil
	}
	if state.ProcessID <= 0 {
		state.ProcessID = os.Getpid()
	}
	if state.Source == "" {
		state.Source = ConnectionSourceSlave
	}
	PruneDeadSlaveConnectionStates(connectionFilePath)
	targetPath := SlaveProcessConnectionFilePath(connectionFilePath, state.ProcessID)
	if targetPath == "" {
		return "", nil
	}
	if err := WriteConnectionState(targetPath, state); err != nil {
		return "", err
	}
	return targetPath, nil
}

// RemoveSlaveConnectionState deletes a slave process's own discovery record on
// clean shutdown and prunes any dead-PID sibling records.
func RemoveSlaveConnectionState(connectionFilePath string, processID int) error {
	targetPath := SlaveProcessConnectionFilePath(connectionFilePath, processID)
	if targetPath == "" {
		return nil
	}
	removeErr := os.Remove(targetPath)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	PruneDeadSlaveConnectionStates(connectionFilePath)
	return removeErr
}

// PruneDeadSlaveConnectionStates removes per-process slave discovery records
// whose process IDs are no longer running.
func PruneDeadSlaveConnectionStates(connectionFilePath string) {
	slavesDirectory := SlaveConnectionsDirectory(connectionFilePath)
	if slavesDirectory == "" {
		return
	}
	entries, err := os.ReadDir(slavesDirectory)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		processID, ok := parseSlaveRecordProcessID(entry.Name())
		if !ok {
			continue
		}
		if !IsProcessAlive(processID) {
			_ = os.Remove(filepath.Join(slavesDirectory, entry.Name()))
		}
	}
}

func parseSlaveRecordProcessID(fileName string) (int, bool) {
	trimmed, hasPrefix := strings.CutPrefix(fileName, "slave-")
	if !hasPrefix {
		return 0, false
	}
	pidText, hasSuffix := strings.CutSuffix(trimmed, ".json")
	if !hasSuffix || pidText == "" {
		return 0, false
	}
	processID, err := strconv.Atoi(pidText)
	if err != nil || processID <= 0 {
		return 0, false
	}
	return processID, true
}

// NormalizeEndpointURL converts an HTTP or WebSocket Orchestra endpoint into a
// canonical http(s)://host[:port][/prefix] URL, stripping implied default ports
// (:80 / :443), preserving the full path prefix, and trimming trailing slashes,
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
	parsed.Host = normalizeEndpointHost(parsed.Scheme, parsed.Host)
	trimLiteralTrailingSlashes(parsed)
	parsed.ForceQuery = false
	parsed.RawQuery = ""
	parsed.Fragment = ""
	parsed.RawFragment = ""
	return strings.TrimRight(parsed.String(), "/")
}

func trimLiteralTrailingSlashes(parsed *url.URL) {
	if parsed.RawPath != "" {
		trimmedRaw := strings.TrimRight(parsed.RawPath, "/")
		removedCount := len(parsed.RawPath) - len(trimmedRaw)
		parsed.RawPath = trimmedRaw
		if removedCount > 0 && removedCount <= len(parsed.Path) {
			parsed.Path = parsed.Path[:len(parsed.Path)-removedCount]
		}
		return
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
}

// NormalizeControlAgentBaseURL normalizes a slave control-agent endpoint into
// its Orchestra master HTTP(S) base URL by stripping a single trailing
// /control-agent segment only when the raw path literally ends with
// /control-agent (before trimming trailing slashes), preserving escaped path
// prefixes and matching slave.Client.controlAgentWebSocketURL.
func NormalizeControlAgentBaseURL(rawEndpoint string) string {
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
		return NormalizeEndpointURL(trimmed)
	}
	if parsed.RawPath != "" {
		if rawPrefix, found := strings.CutSuffix(parsed.RawPath, "/control-agent"); found {
			parsed.RawPath = rawPrefix
			parsed.Path = strings.TrimSuffix(parsed.Path, "/control-agent")
			return NormalizeEndpointURL(parsed.String())
		}
		return NormalizeEndpointURL(trimmed)
	}
	if prefix, found := strings.CutSuffix(parsed.Path, "/control-agent"); found {
		parsed.Path = prefix
		return NormalizeEndpointURL(parsed.String())
	}
	return NormalizeEndpointURL(trimmed)
}

func normalizeEndpointHost(scheme string, rawHost string) string {
	trimmedHost := strings.TrimSpace(rawHost)
	if trimmedHost == "" {
		return ""
	}
	host, port, splitErr := net.SplitHostPort(trimmedHost)
	if splitErr != nil {
		if strings.HasPrefix(trimmedHost, "[") && strings.HasSuffix(trimmedHost, "]") {
			inner := trimmedHost[1 : len(trimmedHost)-1]
			return "[" + lowercaseHostPreserveIPv6Zone(inner) + "]"
		}
		return lowercaseHostPreserveIPv6Zone(trimmedHost)
	}
	normalizedHost := lowercaseHostPreserveIPv6Zone(host)
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		if strings.Contains(normalizedHost, ":") {
			return "[" + normalizedHost + "]"
		}
		return normalizedHost
	}
	return net.JoinHostPort(normalizedHost, port)
}

func lowercaseHostPreserveIPv6Zone(host string) string {
	if address, zone, hasZone := strings.Cut(host, "%"); hasZone {
		return strings.ToLower(address) + "%" + zone
	}
	return strings.ToLower(host)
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
// the local master file (connection.json) and any companion slave discovery
// records (<dir>/slaves/slave-<pid>.json and legacy slave-connection.json).
// A live local master always takes precedence over slave-advertised remote
// masters; when no live local master is running, the most recently updated
// live slave record is returned.
func ResolveActiveConnectionState(connectionFilePath string) (ConnectionState, string, bool, error) {
	return ResolveActiveConnectionStateWithFallback(connectionFilePath, "")
}

// ResolveActiveConnectionStateWithFallback resolves discovery across a primary
// path (for example under XDG_DATA_HOME) and an optional legacy fallback path
// (for example ~/.local/share/orchestra/connection.json during upgrades) using
// strict precedence:
//  1. Live local master in primary path
//  2. Live local master in fallback path
//  3. Live slave in primary path
//  4. Live slave in fallback path
//  5. Stale/non-live fallback (primary before legacy fallback)
func ResolveActiveConnectionStateWithFallback(
	connectionFilePath string,
	fallbackConnectionFilePath string,
) (ConnectionState, string, bool, error) {
	if IsDisabledConnectionFilePath(connectionFilePath) && IsDisabledConnectionFilePath(fallbackConnectionFilePath) {
		return ConnectionState{}, "", false, nil
	}

	primary := inspectConnectionLocation(connectionFilePath)
	var fallback connectionLocationSnapshot
	hasDistinctFallback := !IsDisabledConnectionFilePath(fallbackConnectionFilePath) &&
		(IsDisabledConnectionFilePath(connectionFilePath) ||
			filepath.Clean(strings.TrimSpace(connectionFilePath)) != filepath.Clean(strings.TrimSpace(fallbackConnectionFilePath)))
	if hasDistinctFallback {
		fallback = inspectConnectionLocation(fallbackConnectionFilePath)
	}

	anyLiveSlave := primary.hasLiveSlave || fallback.hasLiveSlave
	primaryHasFallback := anyLiveSlave || fallback.masterPIDAlive

	preferFallbackMaster := primary.masterPIDAlive && fallback.masterPIDAlive &&
		EndpointsMatch(primary.masterState.Endpoint, fallback.masterState.Endpoint) &&
		parseStateTimestamp(fallback.masterState.UpdatedAt).After(parseStateTimestamp(primary.masterState.UpdatedAt))

	if preferFallbackMaster {
		if !anyLiveSlave || isOrchestraMasterHealthy(fallback.masterState, localMasterDialTimeout) {
			return fallback.masterState, fallback.masterPath, true, nil
		}
	}

	// 1. Live local master in primary path.
	if primary.masterPIDAlive && (!primaryHasFallback || isOrchestraMasterHealthy(primary.masterState, localMasterDialTimeout)) {
		return primary.masterState, primary.masterPath, true, nil
	}
	// 2. Live local master in legacy fallback path.
	if fallback.masterPIDAlive && (!anyLiveSlave || isOrchestraMasterHealthy(fallback.masterState, localMasterDialTimeout)) {
		return fallback.masterState, fallback.masterPath, true, nil
	}
	// 3. Live slave in primary path (falling through to a healthy legacy slave if primary slave master is unreachable).
	if primary.hasLiveSlave {
		if fallback.hasLiveSlave &&
			!isOrchestraMasterHealthy(primary.bestLiveSlave.state, localMasterDialTimeout) &&
			isOrchestraMasterHealthy(fallback.bestLiveSlave.state, localMasterDialTimeout) {
			return fallback.bestLiveSlave.state, fallback.bestLiveSlave.path, true, nil
		}
		if primary.hasMaster && primary.masterState.ProcessID == 0 &&
			parseStateTimestamp(primary.masterState.UpdatedAt).After(parseStateTimestamp(primary.bestLiveSlave.state.UpdatedAt)) {
			return primary.masterState, primary.masterPath, true, nil
		}
		return primary.bestLiveSlave.state, primary.bestLiveSlave.path, true, nil
	}
	// 4. Live slave in legacy fallback path.
	if fallback.hasLiveSlave {
		if fallback.hasMaster && fallback.masterState.ProcessID == 0 &&
			parseStateTimestamp(fallback.masterState.UpdatedAt).After(parseStateTimestamp(fallback.bestLiveSlave.state.UpdatedAt)) {
			return fallback.masterState, fallback.masterPath, true, nil
		}
		return fallback.bestLiveSlave.state, fallback.bestLiveSlave.path, true, nil
	}

	// 5. Stale/non-live fallback: prefer primary location, then legacy fallback.
	if state, path, ok := selectStaleLocationState(primary); ok {
		return state, path, true, nil
	}
	if hasDistinctFallback {
		if state, path, ok := selectStaleLocationState(fallback); ok {
			return state, path, true, nil
		}
	}

	if primary.firstError() != nil {
		return ConnectionState{}, "", false, primary.firstError()
	}
	if hasDistinctFallback && fallback.firstError() != nil {
		return ConnectionState{}, "", false, fallback.firstError()
	}
	return ConnectionState{}, "", false, nil
}

type connectionLocationSnapshot struct {
	masterPath     string
	masterState    ConnectionState
	hasMaster      bool
	masterPIDAlive bool
	masterErr      error
	bestLiveSlave  discoveredSlaveCandidate
	hasLiveSlave   bool
	bestDeadSlave  discoveredSlaveCandidate
	hasDeadSlave   bool
	slaveErr       error
}

func (snapshot connectionLocationSnapshot) firstError() error {
	if snapshot.masterErr != nil {
		return snapshot.masterErr
	}
	return snapshot.slaveErr
}

func inspectConnectionLocation(connectionFilePath string) connectionLocationSnapshot {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return connectionLocationSnapshot{}
	}
	trimmedMasterPath := strings.TrimSpace(connectionFilePath)
	masterState, hasMaster, masterErr := ReadConnectionState(trimmedMasterPath)
	if hasMaster && masterState.Source == "" {
		masterState.Source = ConnectionSourceMaster
	}
	bestLiveSlave, hasLiveSlave, bestDeadSlave, hasDeadSlave, slaveErr := selectBestSlaveConnectionState(trimmedMasterPath)
	return connectionLocationSnapshot{
		masterPath:     trimmedMasterPath,
		masterState:    masterState,
		hasMaster:      hasMaster,
		masterPIDAlive: hasMaster && masterState.ProcessID > 0 && IsProcessAlive(masterState.ProcessID),
		masterErr:      masterErr,
		bestLiveSlave:  bestLiveSlave,
		hasLiveSlave:   hasLiveSlave,
		bestDeadSlave:  bestDeadSlave,
		hasDeadSlave:   hasDeadSlave,
		slaveErr:       slaveErr,
	}
}

func selectStaleLocationState(snapshot connectionLocationSnapshot) (ConnectionState, string, bool) {
	if snapshot.hasMaster && !snapshot.hasDeadSlave {
		return snapshot.masterState, snapshot.masterPath, true
	}
	if !snapshot.hasMaster && snapshot.hasDeadSlave {
		return snapshot.bestDeadSlave.state, snapshot.bestDeadSlave.path, true
	}
	if snapshot.hasMaster && snapshot.hasDeadSlave {
		if parseStateTimestamp(snapshot.bestDeadSlave.state.UpdatedAt).After(parseStateTimestamp(snapshot.masterState.UpdatedAt)) {
			return snapshot.bestDeadSlave.state, snapshot.bestDeadSlave.path, true
		}
		return snapshot.masterState, snapshot.masterPath, true
	}
	return ConnectionState{}, "", false
}

// FindMatchingConnectionState searches connectionFilePath (and an optional
// distinct fallbackConnectionFilePath) for a master or slave discovery record
// whose Endpoint matches targetEndpoint, preferring live records in the primary
// location before legacy fallback and stale records.
func FindMatchingConnectionState(
	connectionFilePath string,
	fallbackConnectionFilePath string,
	targetEndpoint string,
) (ConnectionState, string, bool, error) {
	if strings.TrimSpace(targetEndpoint) == "" {
		return ConnectionState{}, "", false, nil
	}
	var locations []string
	if !IsDisabledConnectionFilePath(connectionFilePath) {
		locations = append(locations, strings.TrimSpace(connectionFilePath))
	}
	if !IsDisabledConnectionFilePath(fallbackConnectionFilePath) {
		trimmedFallback := strings.TrimSpace(fallbackConnectionFilePath)
		if len(locations) == 0 || filepath.Clean(locations[0]) != filepath.Clean(trimmedFallback) {
			locations = append(locations, trimmedFallback)
		}
	}
	if len(locations) == 0 {
		return ConnectionState{}, "", false, nil
	}

	var bestLiveMaster *discoveredSlaveCandidate
	var liveSlaveMatch *discoveredSlaveCandidate
	var staleMasterMatch *discoveredSlaveCandidate
	var staleSlaveMatch *discoveredSlaveCandidate
	var firstErr error

	for _, location := range locations {
		masterState, hasMaster, masterErr := ReadConnectionState(location)
		if masterErr != nil && firstErr == nil {
			firstErr = masterErr
		}
		if hasMaster {
			if masterState.Source == "" {
				masterState.Source = ConnectionSourceMaster
			}
			if EndpointsMatch(targetEndpoint, masterState.Endpoint) {
				if masterState.ProcessID > 0 && IsProcessAlive(masterState.ProcessID) {
					if bestLiveMaster == nil ||
						parseStateTimestamp(masterState.UpdatedAt).After(parseStateTimestamp(bestLiveMaster.state.UpdatedAt)) {
						match := discoveredSlaveCandidate{state: masterState, path: location}
						bestLiveMaster = &match
					}
				} else if staleMasterMatch == nil {
					match := discoveredSlaveCandidate{state: masterState, path: location}
					staleMasterMatch = &match
				}
			}
		}

		liveSlaves, deadSlaves, slaveErr := collectSlaveCandidates(location)
		if slaveErr != nil && firstErr == nil {
			firstErr = slaveErr
		}
		if liveSlaveMatch == nil {
			for _, candidate := range liveSlaves {
				if EndpointsMatch(targetEndpoint, candidate.state.Endpoint) {
					match := candidate
					liveSlaveMatch = &match
					break
				}
			}
		}
		if staleSlaveMatch == nil {
			for _, candidate := range deadSlaves {
				if EndpointsMatch(targetEndpoint, candidate.state.Endpoint) {
					match := candidate
					staleSlaveMatch = &match
					break
				}
			}
		}
	}

	if bestLiveMaster != nil {
		return bestLiveMaster.state, bestLiveMaster.path, true, nil
	}
	if liveSlaveMatch != nil {
		return liveSlaveMatch.state, liveSlaveMatch.path, true, nil
	}
	if staleMasterMatch != nil {
		return staleMasterMatch.state, staleMasterMatch.path, true, nil
	}
	if staleSlaveMatch != nil {
		return staleSlaveMatch.state, staleSlaveMatch.path, true, nil
	}
	return ConnectionState{}, "", false, firstErr
}

type discoveredSlaveCandidate struct {
	state ConnectionState
	path  string
}

func collectSlaveCandidates(connectionFilePath string) (
	liveCandidates []discoveredSlaveCandidate,
	deadCandidates []discoveredSlaveCandidate,
	firstErr error,
) {
	var candidatePaths []string
	slavesDirectory := SlaveConnectionsDirectory(connectionFilePath)
	if slavesDirectory != "" {
		if entries, err := os.ReadDir(slavesDirectory); err == nil {
			for _, entry := range entries {
				if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
					continue
				}
				candidatePaths = append(candidatePaths, filepath.Join(slavesDirectory, entry.Name()))
			}
		}
	}
	if legacySlavePath := SlaveConnectionFilePath(connectionFilePath); legacySlavePath != "" {
		candidatePaths = append(candidatePaths, legacySlavePath)
	}

	for _, candidatePath := range candidatePaths {
		state, found, err := ReadConnectionState(candidatePath)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !found {
			continue
		}
		if state.Source == "" {
			state.Source = ConnectionSourceSlave
		}
		candidate := discoveredSlaveCandidate{state: state, path: candidatePath}
		if state.ProcessID > 0 && IsProcessAlive(state.ProcessID) {
			liveCandidates = append(liveCandidates, candidate)
		} else {
			deadCandidates = append(deadCandidates, candidate)
		}
	}

	sortNewestFirst := func(candidates []discoveredSlaveCandidate) {
		slices.SortFunc(candidates, func(first discoveredSlaveCandidate, second discoveredSlaveCandidate) int {
			firstTime := parseStateTimestamp(first.state.UpdatedAt)
			secondTime := parseStateTimestamp(second.state.UpdatedAt)
			if firstTime.After(secondTime) {
				return -1
			}
			if secondTime.After(firstTime) {
				return 1
			}
			return strings.Compare(first.path, second.path)
		})
	}
	sortNewestFirst(liveCandidates)
	sortNewestFirst(deadCandidates)
	return liveCandidates, deadCandidates, firstErr
}

func selectBestSlaveConnectionState(connectionFilePath string) (
	bestLive discoveredSlaveCandidate,
	hasLive bool,
	bestDead discoveredSlaveCandidate,
	hasDead bool,
	firstErr error,
) {
	liveCandidates, deadCandidates, firstErr := collectSlaveCandidates(connectionFilePath)
	if len(deadCandidates) > 0 {
		bestDead = deadCandidates[0]
		hasDead = true
	}

	if len(liveCandidates) == 1 {
		bestLive = liveCandidates[0]
		hasLive = true
	} else if len(liveCandidates) > 1 {
		bestLive = liveCandidates[0]
		hasLive = true
		for _, candidate := range liveCandidates {
			if isOrchestraMasterHealthy(candidate.state, localMasterDialTimeout) {
				bestLive = candidate
				break
			}
		}
	}
	return bestLive, hasLive, bestDead, hasDead, firstErr
}

func isOrchestraMasterHealthy(state ConnectionState, timeout time.Duration) bool {
	baseURL := NormalizeEndpointURL(state.Endpoint)
	if baseURL == "" {
		return false
	}
	httpClient, err := protocol.BuildHTTPClient(state.TLSCACert, state.TLSInsecure, timeout)
	if err != nil {
		return false
	}
	defer httpClient.CloseIdleConnections()
	probeContext, cancelProbe := context.WithTimeout(context.Background(), timeout)
	defer cancelProbe()

	request, err := http.NewRequestWithContext(probeContext, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return false
	}
	request.Close = true
	request.Header.Set("Accept", "application/json")

	response, err := httpClient.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return false
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(response.Body, 64*1024))
	if err != nil {
		return false
	}
	var health struct {
		OK              bool   `json:"ok"`
		Service         string `json:"service"`
		ProtocolVersion string `json:"protocolVersion"`
	}
	if unmarshalErr := json.Unmarshal(bodyBytes, &health); unmarshalErr != nil {
		return false
	}
	if !health.OK || strings.TrimSpace(health.ProtocolVersion) == "" {
		return false
	}
	return health.Service == "orchestra-master"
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
