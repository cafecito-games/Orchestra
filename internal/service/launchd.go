package service

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	launchdLabel            = "games.cafecito.orchestra"
	launchdPlistFileName    = launchdLabel + ".plist"
	launchdOwnershipPrefix  = "<!-- Managed by Orchestra (mode="
	launchdOwnershipSuffix  = ") -->"
	launchdThrottleInterval = 3
)

// LaunchdManager manages the per-user macOS LaunchAgent
// (~/Library/LaunchAgents/games.cafecito.orchestra.plist).
type LaunchdManager struct {
	options         Options
	allowOSFallback bool
}

// NewLaunchdManager constructs a macOS launchd user service manager.
func NewLaunchdManager(options Options) *LaunchdManager {
	allowOSFallback := options.LookupEnvironment == nil
	return &LaunchdManager{
		options:         normalizeOptions(options),
		allowOSFallback: allowOSFallback,
	}
}

func (manager *LaunchdManager) Name() string {
	return "launchd"
}

func (manager *LaunchdManager) UnitPath() (string, error) {
	homeDirectory, err := resolveHomeDirectory(manager.options.LookupEnvironment, manager.allowOSFallback)
	if err != nil {
		return "", err
	}
	return filepath.Join(homeDirectory, "Library", "LaunchAgents", launchdPlistFileName), nil
}

func (manager *LaunchdManager) defaultLogPath() (string, error) {
	if dataRoot, found := manager.options.LookupEnvironment("ORCHESTRA_DATA_ROOT"); found && strings.TrimSpace(dataRoot) != "" {
		return filepath.Join(strings.TrimSpace(dataRoot), "orchestra.log"), nil
	}
	homeDirectory, err := resolveHomeDirectory(manager.options.LookupEnvironment, manager.allowOSFallback)
	if err != nil {
		return "", err
	}
	return filepath.Join(homeDirectory, "Library", "Application Support", "orchestra", "orchestra.log"), nil
}

func (manager *LaunchdManager) domainTarget() string {
	return "gui/" + strconv.Itoa(manager.options.UserID())
}

func (manager *LaunchdManager) serviceTarget() string {
	return manager.domainTarget() + "/" + launchdLabel
}

func (manager *LaunchdManager) Render(spec Spec) ([]byte, error) {
	mode, err := validateRenderSpec(spec)
	if err != nil {
		return nil, err
	}
	logPath := strings.TrimSpace(spec.LogPath)
	if logPath == "" {
		resolvedLogPath, logErr := manager.defaultLogPath()
		if logErr != nil {
			return nil, logErr
		}
		logPath = resolvedLogPath
	}
	if err := validateControlCharacters(logPath, "log path"); err != nil {
		return nil, err
	}

	programArguments := make([]string, 0, 2+len(spec.Arguments))
	programArguments = append(programArguments, spec.BinaryPath, string(mode))
	programArguments = append(programArguments, spec.Arguments...)

	var buffer bytes.Buffer
	buffer.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
	buffer.WriteString("<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n")
	fmt.Fprintf(&buffer, "%s%s%s\n", launchdOwnershipPrefix, mode, launchdOwnershipSuffix)
	buffer.WriteString("<plist version=\"1.0\">\n")
	buffer.WriteString("<dict>\n")
	buffer.WriteString("\t<key>Label</key>\n")
	writePlistString(&buffer, "\t", launchdLabel)
	buffer.WriteString("\t<key>ProgramArguments</key>\n")
	buffer.WriteString("\t<array>\n")
	for _, argument := range programArguments {
		writePlistString(&buffer, "\t\t", argument)
	}
	buffer.WriteString("\t</array>\n")
	buffer.WriteString("\t<key>RunAtLoad</key>\n")
	buffer.WriteString("\t<true/>\n")
	buffer.WriteString("\t<key>KeepAlive</key>\n")
	buffer.WriteString("\t<dict>\n")
	buffer.WriteString("\t\t<key>SuccessfulExit</key>\n")
	buffer.WriteString("\t\t<false/>\n")
	buffer.WriteString("\t</dict>\n")
	buffer.WriteString("\t<key>ThrottleInterval</key>\n")
	fmt.Fprintf(&buffer, "\t<integer>%d</integer>\n", launchdThrottleInterval)
	buffer.WriteString("\t<key>StandardOutPath</key>\n")
	writePlistString(&buffer, "\t", logPath)
	buffer.WriteString("\t<key>StandardErrorPath</key>\n")
	writePlistString(&buffer, "\t", logPath)
	buffer.WriteString("</dict>\n")
	buffer.WriteString("</plist>\n")
	return buffer.Bytes(), nil
}

func (manager *LaunchdManager) Install(ctx context.Context, spec Spec) (InstallResult, error) {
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

	if strings.TrimSpace(spec.LogPath) == "" {
		resolvedLogPath, logErr := manager.defaultLogPath()
		if logErr != nil {
			return InstallResult{}, logErr
		}
		spec.LogPath = resolvedLogPath
	}

	rendered, err := manager.Render(spec)
	if err != nil {
		return InstallResult{}, err
	}

	unitPath, err := manager.UnitPath()
	if err != nil {
		return InstallResult{}, err
	}

	existingBytes, existedBefore, err := readOwnedUnitFile(unitPath, parseLaunchdOwnershipMode)
	if err != nil {
		return InstallResult{}, err
	}

	changed := !existedBefore || !bytes.Equal(existingBytes, rendered)
	restarted := false

	if err := os.MkdirAll(filepath.Dir(spec.LogPath), 0o755); err != nil {
		return InstallResult{}, fmt.Errorf("create log directory %s: %w", filepath.Dir(spec.LogPath), err)
	}

	domainTarget := manager.domainTarget()
	serviceTarget := manager.serviceTarget()

	if changed {
		if writeErr := writeFileAtomically(unitPath, rendered, 0o644); writeErr != nil {
			return InstallResult{}, writeErr
		}
		restorePreviousPlist := func(action string, commandResult CommandResult, commandErr error) error {
			if restoreErr := writeFileAtomically(unitPath, existingBytes, 0o644); restoreErr != nil {
				return fmt.Errorf("%w (also failed to restore previous plist: %w)", formatCommandError(action, commandResult, commandErr), restoreErr)
			}
			return formatCommandError(action+" (restored previous plist)", commandResult, commandErr)
		}
		if existedBefore {
			printResult, printErr := manager.options.RunCommand(ctx, "launchctl", "print", serviceTarget)
			if printErr == nil {
				if bootoutResult, bootoutErr := manager.options.RunCommand(ctx, "launchctl", "bootout", serviceTarget); bootoutErr != nil {
					return InstallResult{}, restorePreviousPlist("launchctl bootout failed", bootoutResult, bootoutErr)
				}
			} else if !isLaunchdServiceNotFound(printResult, printErr) {
				return InstallResult{}, restorePreviousPlist("launchctl print failed", printResult, printErr)
			}
			restarted = true
		}
		if enableResult, enableErr := manager.options.RunCommand(ctx, "launchctl", "enable", serviceTarget); enableErr != nil {
			return InstallResult{}, formatCommandError("launchctl enable failed (unit left in place)", enableResult, enableErr)
		}
		if bootstrapResult, bootstrapErr := manager.options.RunCommand(ctx, "launchctl", "bootstrap", domainTarget, unitPath); bootstrapErr != nil {
			return InstallResult{}, formatCommandError("launchctl bootstrap failed (unit left in place)", bootstrapResult, bootstrapErr)
		}
	} else {
		printResult, printErr := manager.options.RunCommand(ctx, "launchctl", "print", serviceTarget)
		if printErr != nil {
			if !isLaunchdServiceNotFound(printResult, printErr) {
				return InstallResult{}, formatCommandError("launchctl print failed", printResult, printErr)
			}
			if enableResult, enableErr := manager.options.RunCommand(ctx, "launchctl", "enable", serviceTarget); enableErr != nil {
				return InstallResult{}, formatCommandError("launchctl enable failed (unit left in place)", enableResult, enableErr)
			}
			if bootstrapResult, bootstrapErr := manager.options.RunCommand(ctx, "launchctl", "bootstrap", domainTarget, unitPath); bootstrapErr != nil {
				return InstallResult{}, formatCommandError("launchctl bootstrap failed (unit left in place)", bootstrapResult, bootstrapErr)
			}
		} else if !isLaunchdRunning(printResult.Stdout) {
			if enableResult, enableErr := manager.options.RunCommand(ctx, "launchctl", "enable", serviceTarget); enableErr != nil {
				return InstallResult{}, formatCommandError("launchctl enable failed (unit left in place)", enableResult, enableErr)
			}
			if kickstartResult, kickstartErr := manager.options.RunCommand(ctx, "launchctl", "kickstart", serviceTarget); kickstartErr != nil {
				return InstallResult{}, formatCommandError("launchctl kickstart failed (unit left in place)", kickstartResult, kickstartErr)
			}
		}
	}

	var warnings []string
	if HasVersionSegment(spec.BinaryPath) {
		warnings = append(warnings, versionedBinaryWarning(spec.BinaryPath))
	}

	return InstallResult{
		Mode:       mode,
		Manager:    manager.Name(),
		UnitPath:   unitPath,
		BinaryPath: spec.BinaryPath,
		LogPath:    spec.LogPath,
		Changed:    changed,
		Restarted:  restarted,
		Warnings:   warnings,
	}, nil
}

func (manager *LaunchdManager) Uninstall(ctx context.Context) (UninstallResult, error) {
	unitPath, err := manager.UnitPath()
	if err != nil {
		return UninstallResult{}, err
	}

	existingBytes, existed, err := readOwnedUnitFile(unitPath, parseLaunchdOwnershipMode)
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

	mode, _ := parseLaunchdOwnershipMode(existingBytes)
	if err := manager.preflight(ctx); err != nil {
		return UninstallResult{}, err
	}

	serviceTarget := manager.serviceTarget()
	printResult, printErr := manager.options.RunCommand(ctx, "launchctl", "print", serviceTarget)
	if printErr == nil {
		if bootoutResult, bootoutErr := manager.options.RunCommand(ctx, "launchctl", "bootout", serviceTarget); bootoutErr != nil {
			return UninstallResult{}, formatCommandError("launchctl bootout failed", bootoutResult, bootoutErr)
		}
	} else if !isLaunchdServiceNotFound(printResult, printErr) {
		return UninstallResult{}, formatCommandError("launchctl print failed", printResult, printErr)
	}

	if removeErr := os.Remove(unitPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return UninstallResult{}, fmt.Errorf("remove plist %s: %w", unitPath, removeErr)
	}

	return UninstallResult{
		Installed: true,
		Mode:      mode,
		Manager:   manager.Name(),
		UnitPath:  unitPath,
		Removed:   true,
	}, nil
}

func (manager *LaunchdManager) Status(ctx context.Context) (Status, error) {
	unitPath, err := manager.UnitPath()
	if err != nil {
		return Status{}, err
	}

	existingBytes, existed, err := readOwnedUnitFile(unitPath, parseLaunchdOwnershipMode)
	if err != nil {
		return Status{}, err
	}
	if !existed {
		return Status{
			Installed: false,
			State:     StateNotInstalled,
			Manager:   manager.Name(),
			UnitPath:  unitPath,
		}, nil
	}

	mode, _ := parseLaunchdOwnershipMode(existingBytes)
	parsed, parseErr := parseLaunchdPlist(existingBytes)
	if parseErr != nil {
		return Status{}, fmt.Errorf("parse plist %s: %w", unitPath, parseErr)
	}

	binaryPath := ""
	if len(parsed.programArguments) > 0 {
		binaryPath = parsed.programArguments[0]
	}

	status := Status{
		Installed:  true,
		Mode:       mode,
		Manager:    manager.Name(),
		UnitPath:   unitPath,
		BinaryPath: binaryPath,
		LogPath:    parsed.standardOutPath,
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

	printResult, printErr := manager.options.RunCommand(ctx, "launchctl", "print", manager.serviceTarget())
	if printErr != nil {
		if !isLaunchdServiceNotFound(printResult, printErr) {
			return Status{}, formatCommandError("query launchd service state", printResult, printErr)
		}
		status.State = StateStopped
		status.Detail = "not loaded in launchd"
		return status, nil
	}
	if isLaunchdRunning(printResult.Stdout) {
		status.State = StateRunning
		return status, nil
	}
	status.State = StateStopped
	if parsedState := parseLaunchdStateLine(printResult.Stdout); parsedState != "" {
		status.Detail = parsedState
	} else {
		status.Detail = "not running"
	}
	return status, nil
}

func (manager *LaunchdManager) preflight(ctx context.Context) error {
	if _, err := manager.options.LookPath("launchctl"); err != nil {
		return fmt.Errorf("launchctl not found on PATH; macOS user services require launchctl: %w", err)
	}
	domainTarget := manager.domainTarget()
	domainResult, domainErr := manager.options.RunCommand(ctx, "launchctl", "print", domainTarget)
	if domainErr != nil {
		return formatCommandError(
			fmt.Sprintf("no launchd user session available for %s (launchctl print failed)", domainTarget),
			domainResult,
			domainErr,
		)
	}
	return nil
}

func writePlistString(buffer *bytes.Buffer, indent string, value string) {
	buffer.WriteString(indent)
	buffer.WriteString("<string>")
	_ = xml.EscapeText(buffer, []byte(value))
	buffer.WriteString("</string>\n")
}

func parseLaunchdOwnershipMode(content []byte) (Mode, bool) {
	for line := range strings.SplitSeq(string(content), "\n") {
		trimmed := strings.TrimSpace(line)
		afterPrefix, hasPrefix := strings.CutPrefix(trimmed, launchdOwnershipPrefix)
		if !hasPrefix {
			continue
		}
		modeValue, hasSuffix := strings.CutSuffix(afterPrefix, launchdOwnershipSuffix)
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

type parsedLaunchdPlist struct {
	programArguments []string
	standardOutPath  string
}

func parseLaunchdPlist(content []byte) (parsedLaunchdPlist, error) {
	decoder := xml.NewDecoder(bytes.NewReader(content))
	var result parsedLaunchdPlist
	dictDepth := 0
	var currentKey string
	inProgramArgumentsArray := false

	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return parsedLaunchdPlist{}, err
		}
		switch element := token.(type) {
		case xml.StartElement:
			switch element.Name.Local {
			case "dict":
				dictDepth++
			case "key":
				if dictDepth == 1 {
					var keyText string
					if err := decoder.DecodeElement(&keyText, &element); err != nil {
						return parsedLaunchdPlist{}, err
					}
					currentKey = keyText
				}
			case "array":
				if dictDepth == 1 && currentKey == "ProgramArguments" {
					inProgramArgumentsArray = true
				}
			case "string":
				var valueText string
				if err := decoder.DecodeElement(&valueText, &element); err != nil {
					return parsedLaunchdPlist{}, err
				}
				if inProgramArgumentsArray {
					result.programArguments = append(result.programArguments, valueText)
				} else if dictDepth == 1 && currentKey == "StandardOutPath" {
					result.standardOutPath = valueText
					currentKey = ""
				}
			}
		case xml.EndElement:
			switch element.Name.Local {
			case "dict":
				if dictDepth > 0 {
					dictDepth--
				}
			case "array":
				if inProgramArgumentsArray {
					inProgramArgumentsArray = false
					currentKey = ""
				}
			}
		}
	}
	return result, nil
}

func parseLaunchdStateLine(output string) string {
	for line := range strings.SplitSeq(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if value, found := strings.CutPrefix(trimmed, "state = "); found {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func isLaunchdRunning(output string) bool {
	return parseLaunchdStateLine(output) == "running"
}

func isLaunchdServiceNotFound(result CommandResult, err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if result.ExitCode == 113 || result.ExitCode == 3 {
		return true
	}
	combined := strings.ToLower(result.Stderr + "\n" + result.Stdout)
	return strings.Contains(combined, "could not find service")
}
