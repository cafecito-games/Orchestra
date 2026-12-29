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

const AntigravityHookDirEnvironmentVariable = "ORCHESTRA_ANTIGRAVITY_HOOK_DIR"

// AntigravityBridgeRecord describes a live `orchestra mcp` bridge serving an
// Antigravity host process over authenticated loopback HTTP.
type AntigravityBridgeRecord struct {
	BridgePID int    `json:"bridgePid"`
	HostPID   int    `json:"hostPid"`
	Address   string `json:"addr"`
	Token     string `json:"token"`
	StartedAt string `json:"startedAt"`
}

// ResolveAntigravityBridgeRegistryDir resolves the private per-user directory
// storing live Antigravity MCP bridge IPC records. Both `orchestra mcp` and
// `orchestra mcp hook antigravity` call this resolver so profile-level
// connection-file overrides never split bridge and hook directories. When an
// explicit lookupEnvironment has no override or home directory (isolated unit
// tests), it returns "" so tests never touch the operator's real home directory.
func ResolveAntigravityBridgeRegistryDir(lookupEnvironment func(string) (string, bool)) string {
	useOSFallback := lookupEnvironment == nil
	if lookupEnvironment == nil {
		lookupEnvironment = os.LookupEnv
	}
	homeDirectory := resolveHomeDirectory(lookupEnvironment, useOSFallback)

	if explicitDir, found := lookupEnvironment(AntigravityHookDirEnvironmentVariable); found {
		if IsDisabledConnectionFilePath(explicitDir) {
			return ""
		}
		return expandHomePrefix(strings.TrimSpace(explicitDir), homeDirectory)
	}
	if dataRoot, found := lookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(dataRoot), homeDirectory), "antigravity-bridges")
	}
	if xdgDataHome, found := lookupEnvironment("XDG_DATA_HOME"); found && strings.TrimSpace(xdgDataHome) != "" {
		return filepath.Join(expandHomePrefix(strings.TrimSpace(xdgDataHome), homeDirectory), "orchestra", "antigravity-bridges")
	}
	if homeDirectory != "" {
		return filepath.Join(homeDirectory, ".local", "share", "orchestra", "antigravity-bridges")
	}
	if explicitConnectionFile, found := lookupEnvironment("ORCHESTRA_CONNECTION_FILE"); found {
		return AntigravityBridgeRegistryDirForConnectionFile(explicitConnectionFile)
	}
	return ""
}

// AntigravityBridgeRegistryDirForConnectionFile derives the bridge registry
// directory alongside connectionFilePath so isolated data roots never collide.
func AntigravityBridgeRegistryDirForConnectionFile(connectionFilePath string) string {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ""
	}
	return filepath.Join(filepath.Dir(strings.TrimSpace(connectionFilePath)), "antigravity-bridges")
}

// ClaudeBridgeRegistryDir returns the directory for Claude Code bridge records.
// It sits beside the Antigravity one so both follow the same overrides.
func ClaudeBridgeRegistryDir(antigravityRegistryDirectory string) string {
	if strings.TrimSpace(antigravityRegistryDirectory) == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(antigravityRegistryDirectory), "claude-bridges")
}

// AntigravityBridgeRecordPath returns the per-bridge record file path.
func AntigravityBridgeRecordPath(registryDirectory string, bridgePID int) string {
	trimmedDir := strings.TrimSpace(registryDirectory)
	if trimmedDir == "" || bridgePID <= 0 {
		return ""
	}
	return filepath.Join(trimmedDir, fmt.Sprintf("bridge-%d.json", bridgePID))
}

// WriteAntigravityBridgeRecord atomically writes a 0600 bridge record inside a
// 0700 directory and prunes stale dead-PID sibling records.
func WriteAntigravityBridgeRecord(registryDirectory string, record AntigravityBridgeRecord) (string, error) {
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
	PruneDeadAntigravityBridgeRecords(trimmedDir)
	targetPath := AntigravityBridgeRecordPath(trimmedDir, record.BridgePID)
	encodedBytes, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode antigravity bridge record: %w", err)
	}
	encodedBytes = append(encodedBytes, '\n')
	if err := writePrivateFileAtomically(targetPath, encodedBytes); err != nil {
		return "", err
	}
	return targetPath, nil
}

// RemoveAntigravityBridgeRecord removes a bridge's own IPC record on shutdown
// and prunes dead-PID sibling records.
func RemoveAntigravityBridgeRecord(registryDirectory string, bridgePID int) error {
	targetPath := AntigravityBridgeRecordPath(registryDirectory, bridgePID)
	if targetPath == "" {
		return nil
	}
	removeErr := os.Remove(targetPath)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	PruneDeadAntigravityBridgeRecords(registryDirectory)
	return removeErr
}

// PruneDeadAntigravityBridgeRecords removes registration records whose bridge
// process is no longer alive.
func PruneDeadAntigravityBridgeRecords(registryDirectory string) {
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
		bridgePID, ok := parseAntigravityBridgeRecordPID(entry.Name())
		if !ok {
			continue
		}
		if !IsProcessAlive(bridgePID) {
			_ = os.Remove(filepath.Join(trimmedDir, entry.Name()))
		}
	}
}

// FindAntigravityBridgesForHost returns all live bridge records whose HostPID
// matches hostPID. Callers must fail closed unless exactly one match exists.
func FindAntigravityBridgesForHost(registryDirectory string, hostPID int) ([]AntigravityBridgeRecord, error) {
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
	var matches []AntigravityBridgeRecord
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		expectedPID, ok := parseAntigravityBridgeRecordPID(entry.Name())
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
		var record AntigravityBridgeRecord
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

func parseAntigravityBridgeRecordPID(fileName string) (int, bool) {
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

// ResolveHookHostPID identifies the Antigravity host process that launched this
// hook command. Antigravity invokes hooks via `sh -c` (Unix) or `cmd /c`
// (Windows); simple commands may be exec'd directly (1 hop) while compound
// commands keep the shell in between (2 hops). Resolution never walks past a
// non-shell ancestor so a nested Antigravity process cannot match an outer one.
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
