// Package service manages installing, querying, and removing Orchestra as a
// per-user background service on Linux (systemd) and macOS (launchd).
package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
)

// Mode identifies which hub subcommand the installed user service runs.
type Mode string

const (
	ModeMaster Mode = "master"
	ModeRelay  Mode = "relay"
)

// State reports the observed installation and runtime status of the service.
type State string

const (
	StateNotInstalled  State = "not-installed"
	StateRunning       State = "running"
	StateStopped       State = "stopped"
	StateBinaryMissing State = "binary-missing"
)

// ErrForeignUnit is returned when a unit file already exists at Orchestra's
// managed path without an Orchestra ownership marker.
var ErrForeignUnit = errors.New("unit file is not managed by Orchestra")

// ErrUnsupportedPlatform is returned on operating systems without a supported
// user service manager.
var ErrUnsupportedPlatform = errors.New("service management is not supported on this platform")

// CommandResult captures the output and exit status of an external service
// manager command executed without a shell.
type CommandResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// CommandRunner executes an external binary directly with arguments (never
// through a shell).
type CommandRunner func(ctx context.Context, name string, arguments ...string) (CommandResult, error)

// Options configures a service Manager with optional test dependencies.
type Options struct {
	LookupEnvironment func(string) (string, bool)
	LookPath          func(string) (string, error)
	RunCommand        CommandRunner
	ExecutablePath    func() (string, error)
	EvalSymlinks      func(string) (string, error)
	Stat              func(string) (os.FileInfo, error)
	CurrentUser       func() (string, error)
	UserID            func() int
	LingerDirectory   string
}

// Spec describes the hub invocation to render or install into the user service.
type Spec struct {
	Mode       Mode
	BinaryPath string
	Arguments  []string
	LogPath    string
}

// InstallResult summarizes the outcome of installing or updating the service.
type InstallResult struct {
	Mode          Mode     `json:"mode"`
	Manager       string   `json:"manager"`
	UnitPath      string   `json:"unitPath"`
	BinaryPath    string   `json:"binaryPath"`
	LogPath       string   `json:"logPath,omitempty"`
	Changed       bool     `json:"changed"`
	Restarted     bool     `json:"restarted"`
	Lingering     *bool    `json:"lingering,omitempty"`
	LingeringHint string   `json:"lingeringHint,omitempty"`
	Warnings      []string `json:"warnings,omitempty"`
}

// UninstallResult summarizes the outcome of removing the user service.
type UninstallResult struct {
	Installed bool   `json:"installed"`
	Mode      Mode   `json:"mode,omitempty"`
	Manager   string `json:"manager,omitempty"`
	UnitPath  string `json:"unitPath,omitempty"`
	Removed   bool   `json:"removed"`
}

// Status reports the current installation and runtime state of the service.
type Status struct {
	Installed     bool     `json:"installed"`
	State         State    `json:"state"`
	Mode          Mode     `json:"mode,omitempty"`
	Manager       string   `json:"manager,omitempty"`
	UnitPath      string   `json:"unitPath,omitempty"`
	BinaryPath    string   `json:"binaryPath,omitempty"`
	LogPath       string   `json:"logPath,omitempty"`
	Lingering     *bool    `json:"lingering,omitempty"`
	LingeringHint string   `json:"lingeringHint,omitempty"`
	Detail        string   `json:"detail,omitempty"`
	Warnings      []string `json:"warnings,omitempty"`
}

// Manager implements per-user service lifecycle operations for a platform.
type Manager interface {
	Name() string
	UnitPath() (string, error)
	Render(spec Spec) ([]byte, error)
	Install(ctx context.Context, spec Spec) (InstallResult, error)
	Uninstall(ctx context.Context) (UninstallResult, error)
	Status(ctx context.Context) (Status, error)
}

// NewManager returns the platform-appropriate user service Manager.
func NewManager(options Options) Manager {
	return newPlatformManager(options)
}

// ParseMode validates and normalizes a --mode value (defaulting empty to master).
func ParseMode(raw string) (Mode, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", string(ModeMaster):
		return ModeMaster, nil
	case string(ModeRelay):
		return ModeRelay, nil
	default:
		return "", fmt.Errorf("invalid service mode %q (expected %q or %q)", raw, ModeMaster, ModeRelay)
	}
}

// ValidatePassThroughArguments rejects secret-bearing flags and validates the
// remaining server arguments using the authoritative orchestrator parser for
// the chosen mode.
func ValidatePassThroughArguments(
	mode Mode,
	arguments []string,
	lookupEnvironment func(string) (string, bool),
) (orchestrator.Configuration, error) {
	normalizedMode, err := ParseMode(string(mode))
	if err != nil {
		return orchestrator.Configuration{}, err
	}
	if secretErr := RejectSecretFlags(arguments); secretErr != nil {
		return orchestrator.Configuration{}, secretErr
	}
	for _, argument := range arguments {
		if err := validateControlCharacters(argument, "pass-through argument"); err != nil {
			return orchestrator.Configuration{}, err
		}
	}

	validationLookup := pathOnlyEnvironmentLookup(lookupEnvironment)
	if normalizedMode == ModeRelay {
		return orchestrator.ParseRelayConfiguration(arguments, validationLookup)
	}
	return orchestrator.ParseConfiguration(arguments, validationLookup)
}

// RejectSecretFlags refuses --token and other secret-bearing flags so secrets
// are never persisted into service unit files.
func RejectSecretFlags(arguments []string) error {
	for _, argument := range arguments {
		if argument == "--" {
			continue
		}
		if !strings.HasPrefix(argument, "-") || argument == "-" {
			continue
		}
		flagName := strings.TrimLeft(argument, "-")
		if flagName == "" {
			continue
		}
		if beforeEquals, _, hasEquals := strings.Cut(flagName, "="); hasEquals {
			flagName = beforeEquals
		}
		if isSecretFlagName(flagName) {
			return fmt.Errorf("flag --%s cannot be passed to orchestra service install; secrets must not be written into service unit files (Orchestra uses the 0600 token file in its data directory)", flagName)
		}
	}
	return nil
}

func isSecretFlagName(rawName string) bool {
	normalized := strings.ToLower(strings.TrimSpace(rawName))
	if normalized == "" {
		return false
	}
	for _, indicator := range []string{
		"token",
		"secret",
		"password",
		"passwd",
		"api-key",
		"apikey",
		"auth-key",
		"access-key",
		"credential",
		"private-key",
	} {
		if strings.Contains(normalized, indicator) {
			return true
		}
	}
	return false
}

// pathOnlyEnvironmentLookup keeps only home/XDG/data-root path variables when
// validating pass-through flags so caller shell overrides like ORCHESTRA_TOKEN
// or ORCHESTRA_WITH_LOCAL_WORKER do not interfere with service validation.
func pathOnlyEnvironmentLookup(lookup func(string) (string, bool)) func(string) (string, bool) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	return func(key string) (string, bool) {
		switch key {
		case "HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "APPDATA", "AppData", "ORCHESTRA_DATA_ROOT":
			return lookup(key)
		default:
			return "", false
		}
	}
}

// ResolveBinaryPath resolves the current executable to an absolute,
// symlink-free path suitable for embedding in a service unit.
func ResolveBinaryPath(
	executablePath func() (string, error),
	evalSymlinks func(string) (string, error),
	stat func(string) (os.FileInfo, error),
) (string, error) {
	if executablePath == nil {
		executablePath = os.Executable
	}
	if evalSymlinks == nil {
		evalSymlinks = filepath.EvalSymlinks
	}
	if stat == nil {
		stat = os.Stat
	}
	rawPath, err := executablePath()
	if err != nil {
		return "", fmt.Errorf("resolve current executable path: %w", err)
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", errors.New("resolve current executable path: empty path")
	}
	resolved, err := evalSymlinks(rawPath)
	if err != nil {
		return "", fmt.Errorf("resolve executable symlinks for %s: %w", rawPath, err)
	}
	absolute, err := filepath.Abs(resolved)
	if err != nil {
		return "", fmt.Errorf("resolve absolute executable path for %s: %w", resolved, err)
	}
	if !filepath.IsAbs(absolute) {
		return "", fmt.Errorf("resolved executable path %q is not absolute", absolute)
	}
	if err := validateControlCharacters(absolute, "binary path"); err != nil {
		return "", err
	}
	info, err := stat(absolute)
	if err != nil {
		return "", fmt.Errorf("stat resolved binary %s: %w", absolute, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("resolved binary path %s is a directory", absolute)
	}
	return absolute, nil
}

var (
	versionSegmentPattern       = regexp.MustCompile(`^v?[0-9]+\.[0-9]+(\.[0-9]+)?([._-][0-9A-Za-z._-]+)?(\+[0-9A-Za-z._-]+)?$`)
	versionSuffixSegmentPattern = regexp.MustCompile(`-v?[0-9]+\.[0-9]+(\.[0-9]+)?([._-][0-9A-Za-z._-]+)?$`)
)

// HasVersionSegment reports whether binaryPath sits inside a version-specific
// directory (such as Homebrew Caskroom/Cellar or a version-manager install
// tree) that may be removed when Orchestra is upgraded.
func HasVersionSegment(binaryPath string) bool {
	directory := filepath.ToSlash(filepath.Dir(binaryPath))
	for segment := range strings.SplitSeq(directory, "/") {
		if segment == "" {
			continue
		}
		if strings.EqualFold(segment, "caskroom") || strings.EqualFold(segment, "cellar") {
			return true
		}
		if versionSegmentPattern.MatchString(segment) || versionSuffixSegmentPattern.MatchString(segment) {
			return true
		}
	}
	return false
}

func versionedBinaryWarning(binaryPath string) string {
	return fmt.Sprintf(
		"binary path %s contains a version-specific directory segment; upgrades may remove this path (re-run `orchestra service install` after upgrading)",
		binaryPath,
	)
}

func defaultRunCommand(ctx context.Context, name string, arguments ...string) (CommandResult, error) {
	command := exec.CommandContext(ctx, name, arguments...)
	var stdoutBuffer bytes.Buffer
	var stderrBuffer bytes.Buffer
	command.Stdout = &stdoutBuffer
	command.Stderr = &stderrBuffer
	err := command.Run()
	result := CommandResult{
		Stdout: stdoutBuffer.String(),
		Stderr: stderrBuffer.String(),
	}
	if err != nil {
		var exitError *exec.ExitError
		if errors.As(err, &exitError) {
			result.ExitCode = exitError.ExitCode()
		} else {
			result.ExitCode = -1
		}
	}
	return result, err
}

func defaultCurrentUser() (string, error) {
	current, err := user.Current()
	if err != nil {
		return "", err
	}
	return current.Username, nil
}

func normalizeOptions(options Options) Options {
	if options.LookupEnvironment == nil {
		options.LookupEnvironment = os.LookupEnv
	}
	if options.LookPath == nil {
		options.LookPath = exec.LookPath
	}
	if options.RunCommand == nil {
		options.RunCommand = defaultRunCommand
	}
	if options.ExecutablePath == nil {
		options.ExecutablePath = os.Executable
	}
	if options.EvalSymlinks == nil {
		options.EvalSymlinks = filepath.EvalSymlinks
	}
	if options.Stat == nil {
		options.Stat = os.Stat
	}
	if options.CurrentUser == nil {
		options.CurrentUser = defaultCurrentUser
	}
	if options.UserID == nil {
		options.UserID = os.Getuid
	}
	if options.LingerDirectory == "" {
		options.LingerDirectory = "/var/lib/systemd/linger"
	}
	return options
}

func resolveHomeDirectory(lookupEnvironment func(string) (string, bool), allowOSFallback bool) (string, error) {
	if lookupEnvironment != nil {
		if home, found := lookupEnvironment("HOME"); found && strings.TrimSpace(home) != "" {
			return strings.TrimSpace(home), nil
		}
	}
	if allowOSFallback {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home directory: %w", err)
		}
		if strings.TrimSpace(home) != "" {
			return strings.TrimSpace(home), nil
		}
	}
	return "", errors.New("resolve user home directory: HOME is not set")
}

func validateControlCharacters(value string, label string) error {
	for _, character := range value {
		if character == 0 || (character < 0x20 && character != '\t' && character != '\n' && character != '\r') || character == 0x7f {
			return fmt.Errorf("%s contains unsupported control character", label)
		}
	}
	return nil
}

func validateRenderSpec(spec Spec) (Mode, error) {
	mode, err := ParseMode(string(spec.Mode))
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(spec.BinaryPath) == "" {
		return "", errors.New("binary path is required")
	}
	if !filepath.IsAbs(spec.BinaryPath) {
		return "", fmt.Errorf("binary path %q must be absolute", spec.BinaryPath)
	}
	if err := validateControlCharacters(spec.BinaryPath, "binary path"); err != nil {
		return "", err
	}
	if strings.ContainsAny(spec.BinaryPath, "\r\n") {
		return "", errors.New("binary path must not contain newlines")
	}
	if err := RejectSecretFlags(spec.Arguments); err != nil {
		return "", err
	}
	for _, argument := range spec.Arguments {
		if err := validateControlCharacters(argument, "pass-through argument"); err != nil {
			return "", err
		}
	}
	return mode, nil
}

func writeFileAtomically(targetPath string, content []byte, permissions os.FileMode) error {
	parentDirectory := filepath.Dir(targetPath)
	if err := os.MkdirAll(parentDirectory, 0o755); err != nil {
		return fmt.Errorf("create unit directory %s: %w", parentDirectory, err)
	}
	temporaryFile, err := os.CreateTemp(parentDirectory, ".orchestra-service-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary unit file in %s: %w", parentDirectory, err)
	}
	temporaryPath := temporaryFile.Name()
	cleanup := func() {
		_ = temporaryFile.Close()
		_ = os.Remove(temporaryPath)
	}
	if err := temporaryFile.Chmod(permissions); err != nil {
		cleanup()
		return fmt.Errorf("set permissions on temporary unit file: %w", err)
	}
	if _, err := temporaryFile.Write(content); err != nil {
		cleanup()
		return fmt.Errorf("write temporary unit file: %w", err)
	}
	if err := temporaryFile.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temporary unit file: %w", err)
	}
	if err := temporaryFile.Close(); err != nil {
		_ = os.Remove(temporaryPath)
		return fmt.Errorf("close temporary unit file: %w", err)
	}
	if err := os.Rename(temporaryPath, targetPath); err != nil {
		_ = os.Remove(temporaryPath)
		return fmt.Errorf("replace unit file %s: %w", targetPath, err)
	}
	return nil
}

func formatCommandOutput(result CommandResult) string {
	stderr := strings.TrimSpace(result.Stderr)
	stdout := strings.TrimSpace(result.Stdout)
	switch {
	case stderr != "" && stdout != "":
		return stderr + " (" + stdout + ")"
	case stderr != "":
		return stderr
	case stdout != "":
		return stdout
	default:
		return ""
	}
}

func formatCommandError(action string, result CommandResult, err error) error {
	output := formatCommandOutput(result)
	if output != "" {
		return fmt.Errorf("%s: %s: %w", action, output, err)
	}
	return fmt.Errorf("%s: %w", action, err)
}
