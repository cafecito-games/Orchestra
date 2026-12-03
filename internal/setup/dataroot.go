package setup

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// DefaultDataRoot returns the Orchestra-owned data root used when no --data-root is given.
func DefaultDataRoot() string {
	base, err := os.UserConfigDir()
	if err != nil {
		base, _ = os.UserHomeDir()
	}
	return filepath.Join(base, "orchestra")
}

// DefaultDataRootForEnvironment resolves the Orchestra-owned data root from a
// supplied environment lookup when provided, matching os.UserConfigDir platform
// semantics and falling back to DefaultDataRoot.
func DefaultDataRootForEnvironment(lookupEnvironment func(string) (string, bool)) string {
	if lookupEnvironment == nil {
		return DefaultDataRoot()
	}
	if resolved, ok := defaultDataRootForPlatform(runtime.GOOS, lookupEnvironment); ok {
		return resolved
	}
	return DefaultDataRoot()
}

func defaultDataRootForPlatform(goos string, lookupEnvironment func(string) (string, bool)) (string, bool) {
	if dataRoot, found := lookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return strings.TrimSpace(dataRoot), true
	}
	switch goos {
	case "darwin":
		if homeDirectory, found := lookupEnvironment("HOME"); found && strings.TrimSpace(homeDirectory) != "" {
			return filepath.Join(strings.TrimSpace(homeDirectory), "Library", "Application Support", "orchestra"), true
		}
		return "", false
	case "windows":
		for _, variableName := range []string{"AppData", "APPDATA"} {
			if appData, found := lookupEnvironment(variableName); found && strings.TrimSpace(appData) != "" {
				return filepath.Join(strings.TrimSpace(appData), "orchestra"), true
			}
		}
		if userProfile, found := lookupEnvironment("USERPROFILE"); found && strings.TrimSpace(userProfile) != "" {
			return filepath.Join(strings.TrimSpace(userProfile), "orchestra"), true
		}
		return "", false
	default:
		if xdgConfigHome, found := lookupEnvironment("XDG_CONFIG_HOME"); found && strings.TrimSpace(xdgConfigHome) != "" {
			return filepath.Join(strings.TrimSpace(xdgConfigHome), "orchestra"), true
		}
		if homeDirectory, found := lookupEnvironment("HOME"); found && strings.TrimSpace(homeDirectory) != "" {
			return filepath.Join(strings.TrimSpace(homeDirectory), ".config", "orchestra"), true
		}
		return "", false
	}
}
