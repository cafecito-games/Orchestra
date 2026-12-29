package localstate

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// BridgeRecord describes a live `orchestra mcp` bridge serving a
// harness host process over authenticated loopback HTTP.
type BridgeRecord struct {
	BridgePID int    `json:"bridgePid"`
	HostPID   int    `json:"hostPid"`
	Address   string `json:"addr"`
	Token     string `json:"token"`
	StartedAt string `json:"startedAt"`
}

// defaultBridgeRegistryDir places directoryName in Orchestra's data directory. It
// returns "" when the environment names no location to use.
func defaultBridgeRegistryDir(lookupEnvironment func(string) (string, bool), homeDirectory string, directoryName string) string {
	if dataRoot, found := lookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(dataRoot), homeDirectory), directoryName)
	}
	if xdgDataHome, found := lookupEnvironment("XDG_DATA_HOME"); found && strings.TrimSpace(xdgDataHome) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(xdgDataHome), homeDirectory), "orchestra", directoryName)
	}
	if homeDirectory != "" {
		return filepath.Join(homeDirectory, ".local", "share", "orchestra", directoryName)
	}
	if explicitConnectionFile, found := lookupEnvironment("ORCHESTRA_CONNECTION_FILE"); found {
		return bridgeRegistryDirForConnectionFile(explicitConnectionFile, directoryName)
	}
	return ""
}

func bridgeRegistryDirForConnectionFile(connectionFilePath string, directoryName string) string {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ""
	}
	return filepath.Join(filepath.Dir(strings.TrimSpace(connectionFilePath)), directoryName)
}

// BridgeRecordPath returns the per-bridge record file path.
func BridgeRecordPath(registryDirectory string, bridgePID int) string {
	trimmedDir := strings.TrimSpace(registryDirectory)
	if trimmedDir == "" || bridgePID <= 0 {
		return ""
	}
	return filepath.Join(trimmedDir, fmt.Sprintf("bridge-%d.json", bridgePID))
}

// WriteBridgeRecord atomically writes a 0600 bridge record inside a
// 0700 directory and prunes stale dead-PID sibling records.
func WriteBridgeRecord(registryDirectory string, record BridgeRecord) (string, error) {
	trimmedDir := strings.TrimSpace(registryDirectory)
	if trimmedDir == "" {
		return "", nil
	}
	if record.BridgePID <= 0 {
		record.BridgePID = os.Getpid()
	}
	if record.StartedAt == "" {
		record.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	PruneDeadBridgeRecords(trimmedDir)
	targetPath := BridgeRecordPath(trimmedDir, record.BridgePID)
	encodedBytes, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode bridge record: %w", err)
	}
	encodedBytes = append(encodedBytes, '\n')
	if err := writePrivateFileAtomically(targetPath, encodedBytes); err != nil {
		return "", err
	}
	return targetPath, nil
}

// RemoveBridgeRecord removes a bridge's own IPC record on shutdown
// and prunes dead-PID sibling records.
func RemoveBridgeRecord(registryDirectory string, bridgePID int) error {
	targetPath := BridgeRecordPath(registryDirectory, bridgePID)
	if targetPath == "" {
		return nil
	}
	removeErr := os.Remove(targetPath)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	PruneDeadBridgeRecords(registryDirectory)
	return removeErr
}

// PruneDeadBridgeRecords removes registration records whose bridge
// process is no longer alive.
func PruneDeadBridgeRecords(registryDirectory string) {
	trimmedDir := strings.TrimSpace(registryDirectory)
	if trimmedDir == "" {
		return
	}
	entries, err := os.ReadDir(trimmedDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		bridgePID, ok := parseBridgeRecordPID(entry.Name())
		if !ok {
			continue
		}
		if !IsProcessAlive(bridgePID) {
			_ = os.Remove(filepath.Join(trimmedDir, entry.Name()))
		}
	}
}

// FindBridgesForHost returns all live bridge records whose HostPID
// matches hostPID. Callers must fail closed unless exactly one match exists.
func FindBridgesForHost(registryDirectory string, hostPID int) ([]BridgeRecord, error) {
	trimmedDir := strings.TrimSpace(registryDirectory)
	if trimmedDir == "" || hostPID <= 0 {
		return nil, nil
	}
	entries, err := os.ReadDir(trimmedDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var matches []BridgeRecord
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		expectedPID, ok := parseBridgeRecordPID(entry.Name())
		if !ok {
			continue
		}
		recordPath := filepath.Join(trimmedDir, entry.Name())
		info, statErr := os.Lstat(recordPath)
		if statErr != nil || !info.Mode().IsRegular() {
			continue
		}
		rawBytes, readErr := os.ReadFile(recordPath)
		if readErr != nil {
			continue
		}
		var record BridgeRecord
		if json.Unmarshal(rawBytes, &record) != nil {
			continue
		}
		if record.BridgePID != expectedPID || record.HostPID != hostPID {
			continue
		}
		if strings.TrimSpace(record.Address) == "" || strings.TrimSpace(record.Token) == "" {
			continue
		}
		if !IsProcessAlive(record.BridgePID) {
			continue
		}
		matches = append(matches, record)
	}
	return matches, nil
}

func parseBridgeRecordPID(fileName string) (int, bool) {
	trimmed, hasPrefix := strings.CutPrefix(fileName, "bridge-")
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

// ResolveHookHostPID identifies the harness host process that launched this
// command. Antigravity invokes hooks via `sh -c` (Unix) or `cmd /c`
// (Windows); simple commands may be exec'd directly (1 hop) while compound
// commands keep the shell in between (2 hops). Resolution never walks past a
// non-shell ancestor so a nested harness process cannot match an outer one.
func ResolveHookHostPID() int {
	return ResolveHookHostPIDWithInspector(os.Getppid(), inspectProcessParent)
}

// ResolveHookHostPIDWithInspector implements the <=2-hop host PID lookup using
// an injectable process inspector for deterministic unit tests.
func ResolveHookHostPIDWithInspector(
	parentPID int,
	inspect func(pid int) (grandparentPID int, commandName string, ok bool),
) int {
	if parentPID <= 1 {
		return 0
	}
	if inspect == nil {
		return parentPID
	}
	grandparentPID, commandName, ok := inspect(parentPID)
	if ok && grandparentPID > 1 && isHookWrapperShellName(commandName) {
		return grandparentPID
	}
	return parentPID
}

func isHookWrapperShellName(rawCommand string) bool {
	trimmed := strings.TrimSpace(rawCommand)
	if trimmed == "" {
		return false
	}
	// Handle both Unix and Windows path separators regardless of host OS.
	if slashIndex := strings.LastIndexAny(trimmed, `/\`); slashIndex >= 0 {
		trimmed = trimmed[slashIndex+1:]
	}
	normalized := strings.ToLower(strings.TrimPrefix(trimmed, "-"))
	switch normalized {
	case "sh", "dash", "bash", "zsh", "ash", "ksh", "cmd", "cmd.exe":
		return true
	default:
		return false
	}
}
