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
// supplied environment lookup when provided, falling back to DefaultDataRoot.
func DefaultDataRootForEnvironment(lookupEnvironment func(string) (string, bool)) string {
	if lookupEnvironment == nil {
		return DefaultDataRoot()
	}
	if xdgConfigHome, found := lookupEnvironment("XDG_CONFIG_HOME"); found && strings.TrimSpace(xdgConfigHome) != "" {
		return filepath.Join(strings.TrimSpace(xdgConfigHome), "orchestra")
	}
	if runtime.GOOS == "windows" {
		if appData, found := lookupEnvironment("APPDATA"); found && strings.TrimSpace(appData) != "" {
			return filepath.Join(strings.TrimSpace(appData), "orchestra")
		}
	}
	for _, variableName := range []string{"HOME", "USERPROFILE"} {
		if homeDirectory, found := lookupEnvironment(variableName); found && strings.TrimSpace(homeDirectory) != "" {
			cleanHome := strings.TrimSpace(homeDirectory)
			switch runtime.GOOS {
			case "darwin":
				return filepath.Join(cleanHome, "Library", "Application Support", "orchestra")
			case "windows":
				return filepath.Join(cleanHome, "orchestra")
			default:
				return filepath.Join(cleanHome, ".config", "orchestra")
			}
		}
	}
	return DefaultDataRoot()
}
