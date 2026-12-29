package localstate

import (
	"os"
	"strings"
)

const (
	AntigravityHookDirEnvironmentVariable = "ORCHESTRA_ANTIGRAVITY_HOOK_DIR"

	antigravityBridgeDirectoryName = "antigravity-bridges"
)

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
	return defaultBridgeRegistryDir(lookupEnvironment, homeDirectory, antigravityBridgeDirectoryName)
}

// AntigravityBridgeRegistryDirForConnectionFile derives the bridge registry
// directory alongside connectionFilePath so isolated data roots never collide.
func AntigravityBridgeRegistryDirForConnectionFile(connectionFilePath string) string {
	return bridgeRegistryDirForConnectionFile(connectionFilePath, antigravityBridgeDirectoryName)
}
