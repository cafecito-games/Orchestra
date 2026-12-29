package localstate

import "os"

const claudeBridgeDirectoryName = "claude-bridges"

// ResolveClaudeBridgeRegistryDir resolves the private per-user directory storing
// live Claude Code MCP bridge records. `orchestra mcp` and `orchestra mcp
// statusline claude` both use it. Like the Antigravity resolver, it returns ""
// for an explicit lookupEnvironment that names no location.
func ResolveClaudeBridgeRegistryDir(lookupEnvironment func(string) (string, bool)) string {
	useOSFallback := lookupEnvironment == nil
	if lookupEnvironment == nil {
		lookupEnvironment = os.LookupEnv
	}
	homeDirectory := resolveHomeDirectory(lookupEnvironment, useOSFallback)
	return defaultBridgeRegistryDir(lookupEnvironment, homeDirectory, claudeBridgeDirectoryName)
}

// ClaudeBridgeRegistryDirForConnectionFile derives the registry directory
// alongside connectionFilePath so isolated data roots never collide.
func ClaudeBridgeRegistryDirForConnectionFile(connectionFilePath string) string {
	return bridgeRegistryDirForConnectionFile(connectionFilePath, claudeBridgeDirectoryName)
}
