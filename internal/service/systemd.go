package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	systemdUnitName            = "orchestra.service"
	systemdOwnershipLinePrefix = "# Managed by Orchestra (mode="
	systemdOwnershipLineSuffix = ")"
)

// SystemdManager manages the per-user systemd unit (~/.config/systemd/user/orchestra.service).
type SystemdManager struct {
	options         Options
	allowOSFallback bool
}

// NewSystemdManager constructs a Linux systemd user service manager.
func NewSystemdManager(options Options) *SystemdManager {
	allowOSFallback := options.LookupEnvironment == nil
	return &SystemdManager{
		options:         normalizeOptions(options),
		allowOSFallback: allowOSFallback,
	}
}

func (manager *SystemdManager) Name() string {
	return "systemd"
}

func (manager *SystemdManager) UnitPath() (string, error) {
	if xdgConfigHome, found := manager.options.LookupEnvironment("XDG_CONFIG_HOME"); found {
		trimmed := strings.TrimSpace(xdgConfigHome)
		if trimmed != "" && filepath.IsAbs(trimmed) {
			return filepath.Join(trimmed, "systemd", "user", systemdUnitName), nil
		}
	}
	homeDirectory, err := resolveHomeDirectory(manager.options.LookupEnvironment, manager.allowOSFallback)
	if err != nil {
		return "", err
	}
	return filepath.Join(homeDirectory, ".config", "systemd", "user", systemdUnitName), nil
}

func (manager *SystemdManager) Render(spec Spec) ([]byte, error) {
	mode, err := validateRenderSpec(spec)
	if err != nil {
		return nil, err
	}
	execStartArguments := make([]string, 0, 2+len(spec.Arguments))
	execStartArguments = append(execStartArguments, spec.BinaryPath, string(mode))
	execStartArguments = append(execStartArguments, spec.Arguments...)
	execStartLine := formatSystemdExecStart(execStartArguments)

	var buffer bytes.Buffer
	fmt.Fprintf(&buffer, "%s%s%s\n", systemdOwnershipLinePrefix, mode, systemdOwnershipLineSuffix)
	buffer.WriteString("[Unit]\n")
	fmt.Fprintf(&buffer, "Description=Orchestra Hub (%s)\n", mode)
	buffer.WriteString("After=network.target\n")
	buffer.WriteString("\n")
	buffer.WriteString("[Service]\n")
	buffer.WriteString("Type=simple\n")
	fmt.Fprintf(&buffer, "ExecStart=%s\n", execStartLine)
	buffer.WriteString("Restart=on-failure\n")
	buffer.WriteString("RestartSec=3\n")
	buffer.WriteString("\n")
	buffer.WriteString("[Install]\n")
	buffer.WriteString("WantedBy=default.target\n")
	return buffer.Bytes(), nil
}

func (manager *SystemdManager) Install(ctx context.Context, spec Spec) (InstallResult, error) {
	mode, err := ParseMode(string(spec.Mode))
	if err != nil {
		return InstallResult{}, err
	}
	spec.Mode = mode

	if _, err := ValidatePassThroughArguments(mode, spec.Arguments, manager.options.LookupEnvironment); err != nil {
		return InstallResult{}, err
	}

	if err := manager.preflight(ctx); err != nil {
		return InstallResult{}, err
	}

	if strings.TrimSpace(spec.BinaryPath) == "" {
		resolvedBinary, resolveErr := ResolveBinaryPath(manager.options.ExecutablePath, manager.options.EvalSymlinks, manager.options.Stat)
		if resolveErr != nil {
			return InstallResult{}, resolveErr
		}
		spec.BinaryPath = resolvedBinary
	}

	rendered, err := manager.Render(spec)
	if err != nil {
		return InstallResult{}, err
	}

	unitPath, err := manager.UnitPath()
	if err != nil {
		return InstallResult{}, err
	}

	existingBytes, existedBefore, err := readOwnedUnitFile(unitPath, parseSystemdOwnershipMode)
	if err != nil {
		return InstallResult{}, err
	}

	changed := !existedBefore || !bytes.Equal(existingBytes, rendered)
	restarted := false

	if changed {
		if writeErr := writeFileAtomically(unitPath, rendered, 0o644); writeErr != nil {
			return InstallResult{}, writeErr
		}
		rollbackOnUpdateFailure := func(action string, commandResult CommandResult, commandErr error) error {
			if !existedBefore {
				return formatCommandError(action+" (unit left in place)", commandResult, commandErr)
			}
			if restoreErr := writeFileAtomically(unitPath, existingBytes, 0o644); restoreErr != nil {
				return fmt.Errorf("%w (also failed to restore previous unit: %w)", formatCommandError(action, commandResult, commandErr), restoreErr)
			}
			_, _ = manager.options.RunCommand(ctx, "systemctl", "--user", "daemon-reload")
			return formatCommandError(action+" (restored previous unit)", commandResult, commandErr)
		}
		if reloadResult, reloadErr := manager.options.RunCommand(ctx, "systemctl", "--user", "daemon-reload"); reloadErr != nil {
			return InstallResult{}, rollbackOnUpdateFailure("systemctl --user daemon-reload failed", reloadResult, reloadErr)
		}
		if existedBefore {
			if enableResult, enableErr := manager.options.RunCommand(ctx, "systemctl", "--user", "enable", systemdUnitName); enableErr != nil {
				return InstallResult{}, rollbackOnUpdateFailure("systemctl --user enable failed", enableResult, enableErr)
			}
			if restartResult, restartErr := manager.options.RunCommand(ctx, "systemctl", "--user", "restart", systemdUnitName); restartErr != nil {
				return InstallResult{}, rollbackOnUpdateFailure("systemctl --user restart failed", restartResult, restartErr)
			}
			restarted = true
		} else {
			if enableResult, enableErr := manager.options.RunCommand(ctx, "systemctl", "--user", "enable", "--now", systemdUnitName); enableErr != nil {
				return InstallResult{}, rollbackOnUpdateFailure("systemctl --user enable --now failed", enableResult, enableErr)
			}
		}
	} else {
		if reloadResult, reloadErr := manager.options.RunCommand(ctx, "systemctl", "--user", "daemon-reload"); reloadErr != nil {
			return InstallResult{}, formatCommandError("systemctl --user daemon-reload failed (unit left in place)", reloadResult, reloadErr)
		}
		if enableResult, enableErr := manager.options.RunCommand(ctx, "systemctl", "--user", "enable", "--now", systemdUnitName); enableErr != nil {
			return InstallResult{}, formatCommandError("systemctl --user enable --now failed (unit left in place)", enableResult, enableErr)
		}
	}

	lingering, lingeringHint := manager.inspectLingering(ctx)
	var warnings []string
	if HasVersionSegment(spec.BinaryPath) {
		warnings = append(warnings, versionedBinaryWarning(spec.BinaryPath))
	}

	return InstallResult{
		Mode:          mode,
		Manager:       manager.Name(),
		UnitPath:      unitPath,
		BinaryPath:    spec.BinaryPath,
		Changed:       changed,
		Restarted:     restarted,
		Lingering:     lingering,
		LingeringHint: lingeringHint,
		Warnings:      warnings,
	}, nil
}

func (manager *SystemdManager) Uninstall(ctx context.Context) (UninstallResult, error) {
	unitPath, err := manager.UnitPath()
	if err != nil {
		return UninstallResult{}, err
	}

	existingBytes, existed, err := readOwnedUnitFile(unitPath, parseSystemdOwnershipMode)
	if err != nil {
		return UninstallResult{}, err
	}
	if !existed {
		return UninstallResult{
			Installed: false,
			Manager:   manager.Name(),
			UnitPath:  unitPath,
			Removed:   false,
		}, nil
	}

	mode, _ := parseSystemdOwnershipMode(existingBytes)
	if err := manager.preflight(ctx); err != nil {
		return UninstallResult{}, err
	}

	if stopResult, stopErr := manager.options.RunCommand(ctx, "systemctl", "--user", "stop", systemdUnitName); stopErr != nil {
		if !isSystemdUnitMissingResult(stopResult, stopErr) {
			return UninstallResult{}, formatCommandError("systemctl --user stop failed", stopResult, stopErr)
		}
	}
	if disableResult, disableErr := manager.options.RunCommand(ctx, "systemctl", "--user", "disable", systemdUnitName); disableErr != nil {
		if !isSystemdUnitMissingResult(disableResult, disableErr) {
			return UninstallResult{}, formatCommandError("systemctl --user disable failed", disableResult, disableErr)
		}
	}

	if removeErr := os.Remove(unitPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return UninstallResult{}, fmt.Errorf("remove unit file %s: %w", unitPath, removeErr)
	}
	if reloadResult, reloadErr := manager.options.RunCommand(ctx, "systemctl", "--user", "daemon-reload"); reloadErr != nil {
		return UninstallResult{}, formatCommandError("systemctl --user daemon-reload failed after removing unit", reloadResult, reloadErr)
	}

	return UninstallResult{
		Installed: true,
		Mode:      mode,
		Manager:   manager.Name(),
		UnitPath:  unitPath,
		Removed:   true,
	}, nil
}

func (manager *SystemdManager) Status(ctx context.Context) (Status, error) {
	unitPath, err := manager.UnitPath()
	if err != nil {
		return Status{}, err
	}

	lingering, lingeringHint := manager.inspectLingering(ctx)

	existingBytes, existed, err := readOwnedUnitFile(unitPath, parseSystemdOwnershipMode)
	if err != nil {
		return Status{}, err
	}
	if !existed {
		return Status{
			Installed:     false,
			State:         StateNotInstalled,
			Manager:       manager.Name(),
			UnitPath:      unitPath,
			Lingering:     lingering,
			LingeringHint: lingeringHint,
		}, nil
	}

	mode, _ := parseSystemdOwnershipMode(existingBytes)
	binaryPath, parseErr := extractSystemdBinaryPath(existingBytes)
	if parseErr != nil {
		return Status{}, fmt.Errorf("parse ExecStart in %s: %w", unitPath, parseErr)
	}

	status := Status{
		Installed:     true,
		Mode:          mode,
		Manager:       manager.Name(),
		UnitPath:      unitPath,
		BinaryPath:    binaryPath,
		Lingering:     lingering,
		LingeringHint: lingeringHint,
	}

	if binaryPath != "" {
		if _, statErr := manager.options.Stat(binaryPath); statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				status.State = StateBinaryMissing
				status.Detail = fmt.Sprintf("binary not found at %s; re-run `orchestra service install` with the current binary", binaryPath)
				return status, nil
			}
			return Status{}, fmt.Errorf("inspect service binary %s: %w", binaryPath, statErr)
		}
	}

	if err := manager.preflight(ctx); err != nil {
		return Status{}, err
	}

	activeResult, activeErr := manager.options.RunCommand(ctx, "systemctl", "--user", "is-active", systemdUnitName)
	activeState := strings.TrimSpace(activeResult.Stdout)
	switch activeState {
	case "active", "reloading":
		status.State = StateRunning
		return status, nil
	case "inactive", "failed", "activating", "deactivating", "maintenance":
		status.State = StateStopped
		status.Detail = activeState
		return status, nil
	default:
		if activeErr != nil {
			return Status{}, formatCommandError("query systemd user service state", activeResult, activeErr)
		}
		status.State = StateStopped
		status.Detail = activeState
		return status, nil
	}
}

func (manager *SystemdManager) preflight(ctx context.Context) error {
	if _, err := manager.options.LookPath("systemctl"); err != nil {
		return fmt.Errorf("systemctl not found on PATH; systemd user services require systemctl: %w", err)
	}
	sessionResult, sessionErr := manager.options.RunCommand(ctx, "systemctl", "--user", "show-environment")
	if sessionErr != nil {
		return formatCommandError("no systemd user service manager session available (systemctl --user show-environment failed)", sessionResult, sessionErr)
	}
	return nil
}

func (manager *SystemdManager) inspectLingering(ctx context.Context) (*bool, string) {
	username := manager.resolveUsername()
	hint := "loginctl enable-linger"
	if username != "" {
		hint = "loginctl enable-linger " + username
	}

	if username != "" {
		if _, lookErr := manager.options.LookPath("loginctl"); lookErr == nil {
			result, err := manager.options.RunCommand(ctx, "loginctl", "show-user", username, "-p", "Linger", "--value")
			if err == nil {
				value := strings.ToLower(strings.TrimSpace(result.Stdout))
				if value == "yes" {
					return new(true), ""
				}
				if value == "no" {
					return new(false), hint
				}
			}
		}
		if manager.options.LingerDirectory != "" {
			lingerPath := filepath.Join(manager.options.LingerDirectory, username)
			if _, statErr := manager.options.Stat(lingerPath); statErr == nil {
				return new(true), ""
			} else if errors.Is(statErr, os.ErrNotExist) {
				if _, dirErr := manager.options.Stat(manager.options.LingerDirectory); dirErr == nil {
					return new(false), hint
				}
			}
		}
	}
	return nil, hint
}

func (manager *SystemdManager) resolveUsername() string {
	if manager.options.LookupEnvironment != nil {
		if userEnv, found := manager.options.LookupEnvironment("USER"); found && strings.TrimSpace(userEnv) != "" {
			return strings.TrimSpace(userEnv)
		}
	}
	if manager.options.CurrentUser != nil {
		if name, err := manager.options.CurrentUser(); err == nil && strings.TrimSpace(name) != "" {
			return strings.TrimSpace(name)
		}
	}
	return ""
}

func isSystemdUnitMissingResult(result CommandResult, err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if result.ExitCode == 5 {
		return true
	}
	combined := strings.ToLower(result.Stderr + "\n" + result.Stdout)
	return strings.Contains(combined, "not loaded") ||
		strings.Contains(combined, "does not exist") ||
		strings.Contains(combined, "no such file")
}

func parseSystemdOwnershipMode(content []byte) (Mode, bool) {
	for line := range strings.SplitSeq(string(content), "\n") {
		trimmed := strings.TrimSpace(line)
		afterPrefix, hasPrefix := strings.CutPrefix(trimmed, systemdOwnershipLinePrefix)
		if !hasPrefix {
			continue
		}
		modeValue, hasSuffix := strings.CutSuffix(afterPrefix, systemdOwnershipLineSuffix)
		if !hasSuffix {
			continue
		}
		mode, err := ParseMode(modeValue)
		if err == nil && modeValue != "" {
			return mode, true
		}
	}
	return "", false
}

func readOwnedUnitFile(unitPath string, parseOwnership func([]byte) (Mode, bool)) ([]byte, bool, error) {
	existingBytes, err := os.ReadFile(unitPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read unit file %s: %w", unitPath, err)
	}
	if _, owned := parseOwnership(existingBytes); !owned {
		return nil, true, fmt.Errorf("%w: %s (missing Orchestra ownership marker)", ErrForeignUnit, unitPath)
	}
	return existingBytes, true, nil
}

func formatSystemdExecStart(arguments []string) string {
	formatted := make([]string, len(arguments))
	for index, argument := range arguments {
		formatted[index] = quoteSystemdArgument(argument)
	}
	return strings.Join(formatted, " ")
}

// quoteSystemdArgument escapes a single ExecStart argument according to
// systemd.syntax(7) and systemd.service(5) rules.
func quoteSystemdArgument(argument string) string {
	// Escape systemd specifier (%) and environment variable ($) expansions first.
	escaped := strings.ReplaceAll(argument, "%", "%%")
	escaped = strings.ReplaceAll(escaped, "$", "$$")

	needsQuotes := escaped == "" ||
		strings.ContainsAny(escaped, " \t\n\r\"'\\;#")
	if !needsQuotes {
		return escaped
	}

	var builder strings.Builder
	builder.WriteByte('"')
	for _, character := range escaped {
		switch character {
		case '\\':
			builder.WriteString(`\\`)
		case '"':
			builder.WriteString(`\"`)
		case '\n':
			builder.WriteString(`\n`)
		case '\r':
			builder.WriteString(`\r`)
		case '\t':
			builder.WriteString(`\t`)
		default:
			builder.WriteRune(character)
		}
	}
	builder.WriteByte('"')
	return builder.String()
}

func extractSystemdBinaryPath(unitContent []byte) (string, error) {
	for line := range strings.SplitSeq(string(unitContent), "\n") {
		trimmed := strings.TrimSpace(line)
		value, found := strings.CutPrefix(trimmed, "ExecStart=")
		if !found {
			continue
		}
		arguments, err := parseSystemdExecStart(value)
		if err != nil {
			return "", err
		}
		if len(arguments) == 0 {
			return "", errors.New("empty ExecStart value")
		}
		return arguments[0], nil
	}
	return "", errors.New("missing ExecStart directive")
}

func parseSystemdExecStart(raw string) ([]string, error) {
	var arguments []string
	var current strings.Builder
	inToken := false
	inDoubleQuotes := false
	inSingleQuotes := false

	for index := 0; index < len(raw); index++ {
		character := raw[index]
		switch {
		case inDoubleQuotes:
			switch {
			case character == '\\' && index+1 < len(raw):
				index++
				switch raw[index] {
				case 'n':
					current.WriteByte('\n')
				case 'r':
					current.WriteByte('\r')
				case 't':
					current.WriteByte('\t')
				case '\\', '"':
					current.WriteByte(raw[index])
				default:
					current.WriteByte(raw[index])
				}
			case character == '"':
				inDoubleQuotes = false
			default:
				current.WriteByte(character)
			}
		case inSingleQuotes:
			if character == '\'' {
				inSingleQuotes = false
			} else {
				current.WriteByte(character)
			}
		default:
			switch character {
			case ' ', '\t':
				if inToken {
					arguments = append(arguments, unescapeSystemdExpansions(current.String()))
					current.Reset()
					inToken = false
				}
			case '"':
				inToken = true
				inDoubleQuotes = true
			case '\'':
				inToken = true
				inSingleQuotes = true
			case '\\':
				inToken = true
				if index+1 < len(raw) {
					index++
					current.WriteByte(raw[index])
				}
			default:
				inToken = true
				current.WriteByte(character)
			}
		}
	}
	if inDoubleQuotes || inSingleQuotes {
		return nil, errors.New("unterminated quote in ExecStart")
	}
	if inToken {
		arguments = append(arguments, unescapeSystemdExpansions(current.String()))
	}
	return arguments, nil
}

func unescapeSystemdExpansions(value string) string {
	value = strings.ReplaceAll(value, "%%", "%")
	value = strings.ReplaceAll(value, "$$", "$")
	return value
}
