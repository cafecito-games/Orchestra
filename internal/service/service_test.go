package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordedCommand struct {
	name      string
	arguments []string
}

func (command recordedCommand) String() string {
	if len(command.arguments) == 0 {
		return command.name
	}
	return command.name + " " + strings.Join(command.arguments, " ")
}

type fakeCommandRunner struct {
	recorded []recordedCommand
	handler  func(ctx context.Context, name string, arguments ...string) (CommandResult, error)
}

func (runner *fakeCommandRunner) run(ctx context.Context, name string, arguments ...string) (CommandResult, error) {
	copied := append([]string(nil), arguments...)
	runner.recorded = append(runner.recorded, recordedCommand{name: name, arguments: copied})
	if runner.handler != nil {
		return runner.handler(ctx, name, arguments...)
	}
	return CommandResult{}, nil
}

func (runner *fakeCommandRunner) commands() []string {
	lines := make([]string, len(runner.recorded))
	for index, entry := range runner.recorded {
		lines[index] = entry.String()
	}
	return lines
}

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

func writeFakeBinary(t *testing.T, path string) string {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755))
	// Services record symlink-free binary paths, and the macOS temporary directory is behind a symlink.
	resolvedPath, err := filepath.EvalSymlinks(path)
	require.NoError(t, err)
	return resolvedPath
}

func TestSystemdRenderGolden(t *testing.T) {
	t.Parallel()

	manager := NewSystemdManager(Options{
		LookupEnvironment: mapLookup(map[string]string{"HOME": "/home/alice"}),
	})

	t.Run("master default", func(t *testing.T) {
		t.Parallel()
		rendered, err := manager.Render(Spec{
			Mode:       ModeMaster,
			BinaryPath: "/usr/local/bin/orchestra",
		})
		require.NoError(t, err)

		expected := strings.Join([]string{
			"# Managed by Orchestra (mode=master)",
			"[Unit]",
			"Description=Orchestra Hub (master)",
			"After=network.target",
			"",
			"[Service]",
			"Type=simple",
			"ExecStart=/usr/local/bin/orchestra master",
			"Restart=on-failure",
			"RestartSec=3",
			"",
			"[Install]",
			"WantedBy=default.target",
			"",
		}, "\n")
		assert.Equal(t, expected, string(rendered))
	})

	t.Run("relay with spaces quotes and systemd specials", func(t *testing.T) {
		t.Parallel()
		binaryPath := `/opt/My Apps/orchestra`
		arguments := []string{
			"--listen", "127.0.0.1:9000",
			"--data-dir", `/home/alice/My Data/100% $HOME "quoted" \dir`,
			"--tailscale-allow-user", "alice's@example.com",
		}
		rendered, err := manager.Render(Spec{
			Mode:       ModeRelay,
			BinaryPath: binaryPath,
			Arguments:  arguments,
		})
		require.NoError(t, err)

		expected := strings.Join([]string{
			"# Managed by Orchestra (mode=relay)",
			"[Unit]",
			"Description=Orchestra Hub (relay)",
			"After=network.target",
			"",
			"[Service]",
			"Type=simple",
			`ExecStart="/opt/My Apps/orchestra" relay --listen 127.0.0.1:9000 --data-dir "/home/alice/My Data/100%% $$HOME \"quoted\" \\dir" --tailscale-allow-user "alice's@example.com"`,
			"Restart=on-failure",
			"RestartSec=3",
			"",
			"[Install]",
			"WantedBy=default.target",
			"",
		}, "\n")
		assert.Equal(t, expected, string(rendered))

		extractedBinary, parseErr := extractSystemdBinaryPath(rendered)
		require.NoError(t, parseErr)
		assert.Equal(t, binaryPath, extractedBinary)

		var execLine string
		for line := range strings.SplitSeq(string(rendered), "\n") {
			if value, ok := strings.CutPrefix(line, "ExecStart="); ok {
				execLine = value
				break
			}
		}
		parsedArgs, err := parseSystemdExecStart(execLine)
		require.NoError(t, err)
		expectedVector := append([]string{binaryPath, "relay"}, arguments...)
		assert.Equal(t, expectedVector, parsedArgs)
	})
}

func TestLaunchdRenderGolden(t *testing.T) {
	t.Parallel()

	manager := NewLaunchdManager(Options{
		LookupEnvironment: mapLookup(map[string]string{"HOME": "/Users/alice"}),
	})

	t.Run("master default", func(t *testing.T) {
		t.Parallel()
		rendered, err := manager.Render(Spec{
			Mode:       ModeMaster,
			BinaryPath: "/usr/local/bin/orchestra",
		})
		require.NoError(t, err)

		expected := strings.Join([]string{
			`<?xml version="1.0" encoding="UTF-8"?>`,
			`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">`,
			`<!-- Managed by Orchestra (mode=master) -->`,
			`<plist version="1.0">`,
			`<dict>`,
			"\t<key>Label</key>",
			"\t<string>games.cafecito.orchestra</string>",
			"\t<key>ProgramArguments</key>",
			"\t<array>",
			"\t\t<string>/usr/local/bin/orchestra</string>",
			"\t\t<string>master</string>",
			"\t</array>",
			"\t<key>RunAtLoad</key>",
			"\t<true/>",
			"\t<key>KeepAlive</key>",
			"\t<dict>",
			"\t\t<key>SuccessfulExit</key>",
			"\t\t<false/>",
			"\t</dict>",
			"\t<key>ThrottleInterval</key>",
			"\t<integer>3</integer>",
			"\t<key>StandardOutPath</key>",
			"\t<string>/Users/alice/Library/Application Support/orchestra/orchestra.log</string>",
			"\t<key>StandardErrorPath</key>",
			"\t<string>/Users/alice/Library/Application Support/orchestra/orchestra.log</string>",
			`</dict>`,
			`</plist>`,
			"",
		}, "\n")
		assert.Equal(t, expected, string(rendered))
	})

	t.Run("relay with spaces quotes and xml specials", func(t *testing.T) {
		t.Parallel()
		binaryPath := "/Users/alice/My Apps/orchestra"
		arguments := []string{
			"--listen", "127.0.0.1:9000",
			"--data-dir", `/Users/alice/Data & Logs/<"quoted">/'single'`,
		}
		rendered, err := manager.Render(Spec{
			Mode:       ModeRelay,
			BinaryPath: binaryPath,
			Arguments:  arguments,
		})
		require.NoError(t, err)

		expected := strings.Join([]string{
			`<?xml version="1.0" encoding="UTF-8"?>`,
			`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">`,
			`<!-- Managed by Orchestra (mode=relay) -->`,
			`<plist version="1.0">`,
			`<dict>`,
			"\t<key>Label</key>",
			"\t<string>games.cafecito.orchestra</string>",
			"\t<key>ProgramArguments</key>",
			"\t<array>",
			"\t\t<string>/Users/alice/My Apps/orchestra</string>",
			"\t\t<string>relay</string>",
			"\t\t<string>--listen</string>",
			"\t\t<string>127.0.0.1:9000</string>",
			"\t\t<string>--data-dir</string>",
			"\t\t<string>/Users/alice/Data &amp; Logs/&lt;&#34;quoted&#34;&gt;/&#39;single&#39;</string>",
			"\t</array>",
			"\t<key>RunAtLoad</key>",
			"\t<true/>",
			"\t<key>KeepAlive</key>",
			"\t<dict>",
			"\t\t<key>SuccessfulExit</key>",
			"\t\t<false/>",
			"\t</dict>",
			"\t<key>ThrottleInterval</key>",
			"\t<integer>3</integer>",
			"\t<key>StandardOutPath</key>",
			"\t<string>/Users/alice/Library/Application Support/orchestra/orchestra.log</string>",
			"\t<key>StandardErrorPath</key>",
			"\t<string>/Users/alice/Library/Application Support/orchestra/orchestra.log</string>",
			`</dict>`,
			`</plist>`,
			"",
		}, "\n")
		assert.Equal(t, expected, string(rendered))

		parsed, err := parseLaunchdPlist(rendered)
		require.NoError(t, err)
		expectedVector := append([]string{binaryPath, "relay"}, arguments...)
		assert.Equal(t, expectedVector, parsed.programArguments)
		assert.Equal(t, "/Users/alice/Library/Application Support/orchestra/orchestra.log", parsed.standardOutPath)
	})
}

func TestValidatePassThroughArguments(t *testing.T) {
	t.Parallel()

	env := mapLookup(map[string]string{
		"HOME":                        t.TempDir(),
		"ORCHESTRA_TOKEN":             "env-secret-should-be-ignored",
		"ORCHESTRA_WITH_LOCAL_WORKER": "true",
		"ORCHESTRA_TLS_CERT":          "/tmp/only-cert.pem",
	})

	cases := []struct {
		name        string
		mode        Mode
		arguments   []string
		expectError string
		forbidText  string
	}{
		{
			name:      "master valid defaults",
			mode:      ModeMaster,
			arguments: nil,
		},
		{
			name:      "master valid flags with spaces and tls paths",
			mode:      ModeMaster,
			arguments: []string{"--listen", "127.0.0.1:9999", "--data-dir", "/tmp/my token dir", "--tls-cert", "/tmp/cert.pem", "--tls-key", "/tmp/key.pem"},
		},
		{
			name:      "relay ignores caller shell ORCHESTRA_WITH_LOCAL_WORKER",
			mode:      ModeRelay,
			arguments: []string{"--listen", "127.0.0.1:9999"},
		},
		{
			name:        "refuses --token space value without leaking secret",
			mode:        ModeMaster,
			arguments:   []string{"--token", "super-secret-value-123"},
			expectError: "flag --token cannot be passed",
			forbidText:  "super-secret-value-123",
		},
		{
			name:        "refuses -token=value without leaking secret",
			mode:        ModeRelay,
			arguments:   []string{"-token=super-secret-value-456"},
			expectError: "flag --token cannot be passed",
			forbidText:  "super-secret-value-456",
		},
		{
			name:        "refuses --token after double dash without leaking secret",
			mode:        ModeMaster,
			arguments:   []string{"--", "--token", "super-secret-value-789"},
			expectError: "flag --token cannot be passed",
			forbidText:  "super-secret-value-789",
		},
		{
			name:        "refuses other secret-bearing flags",
			mode:        ModeMaster,
			arguments:   []string{"--api-key", "sk-live-secret"},
			expectError: "flag --api-key cannot be passed",
			forbidText:  "sk-live-secret",
		},
		{
			name:        "rejects unknown flag via orchestrator parser",
			mode:        ModeMaster,
			arguments:   []string{"--not-a-real-flag"},
			expectError: "not-a-real-flag",
		},
		{
			name:        "rejects unpaired tls cert",
			mode:        ModeMaster,
			arguments:   []string{"--tls-cert", "/tmp/cert.pem"},
			expectError: "--tls-cert and --tls-key must be provided together",
		},
		{
			name:        "rejects master-only flag in relay mode",
			mode:        ModeRelay,
			arguments:   []string{"--with-local-worker"},
			expectError: "--with-local-worker is unavailable in relay mode",
		},
		{
			name:        "rejects positional arguments",
			mode:        ModeMaster,
			arguments:   []string{"unexpected"},
			expectError: "unexpected positional arguments",
		},
		{
			name:        "rejects help flag in pass-through",
			mode:        ModeMaster,
			arguments:   []string{"--help"},
			expectError: "help requested",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			_, err := ValidatePassThroughArguments(testCase.mode, testCase.arguments, env)
			if testCase.expectError == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), testCase.expectError)
			if testCase.forbidText != "" {
				assert.NotContains(t, err.Error(), testCase.forbidText)
			}
		})
	}
}

func TestHasVersionSegment(t *testing.T) {
	t.Parallel()

	cases := []struct {
		path      string
		versioned bool
	}{
		{path: "/opt/homebrew/Caskroom/orchestra/0.4.2/orchestra", versioned: true},
		{path: "/usr/local/Caskroom/orchestra/1.0.0/orchestra", versioned: true},
		{path: "/opt/homebrew/Cellar/orchestra/0.4.2/bin/orchestra", versioned: true},
		{path: "/home/alice/.local/share/mise/installs/orchestra/v0.5.0/orchestra", versioned: true},
		{path: "/opt/orchestra/orchestra-1.2.3/orchestra", versioned: true},
		{path: "/opt/orchestra/0.9/orchestra", versioned: true},
		{path: "/usr/local/bin/orchestra", versioned: false},
		{path: "/home/alice/.local/bin/orchestra", versioned: false},
		{path: "/Users/alice/go/bin/orchestra", versioned: false},
		{path: "/tmp/TestService12345/001/bin/orchestra", versioned: false},
	}

	for _, testCase := range cases {
		t.Run(testCase.path, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, testCase.versioned, HasVersionSegment(testCase.path))
		})
	}
}

func TestResolveBinaryPathFollowsSymlinks(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	target := writeFakeBinary(t, filepath.Join(root, "Caskroom", "orchestra", "0.4.2", "orchestra"))
	link := filepath.Join(root, "bin", "orchestra")
	require.NoError(t, os.MkdirAll(filepath.Dir(link), 0o755))
	require.NoError(t, os.Symlink(target, link))

	resolved, err := ResolveBinaryPath(func() (string, error) { return link, nil }, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, target, resolved)
	assert.True(t, HasVersionSegment(resolved))
}

func TestUnsupportedManagerFailsClosed(t *testing.T) {
	t.Parallel()

	manager := NewUnsupportedManager("windows")
	ctx := t.Context()

	_, err := manager.UnitPath()
	require.ErrorIs(t, err, ErrUnsupportedPlatform)
	assert.Contains(t, err.Error(), "windows")

	_, err = manager.Render(Spec{Mode: ModeMaster, BinaryPath: "/usr/local/bin/orchestra"})
	require.ErrorIs(t, err, ErrUnsupportedPlatform)
	assert.Contains(t, err.Error(), "windows")

	_, err = manager.Install(ctx, Spec{Mode: ModeMaster})
	require.ErrorIs(t, err, ErrUnsupportedPlatform)
	assert.Contains(t, err.Error(), "windows")

	_, err = manager.Uninstall(ctx)
	require.ErrorIs(t, err, ErrUnsupportedPlatform)
	assert.Contains(t, err.Error(), "windows")

	_, err = manager.Status(ctx)
	require.ErrorIs(t, err, ErrUnsupportedPlatform)
	assert.Contains(t, err.Error(), "windows")
}

func TestSystemdLifecycleIdempotencyAndFailClosed(t *testing.T) {
	t.Parallel()

	t.Run("install idempotent reinstall changed reinstall status and uninstall preserve data", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		xdgConfig := filepath.Join(root, "xdg-config")
		binaryPath := writeFakeBinary(t, filepath.Join(root, "bin", "orchestra"))

		// Seed hub data that uninstall must never touch.
		dataDirectory := filepath.Join(root, "data")
		require.NoError(t, os.MkdirAll(dataDirectory, 0o700))
		tokenFile := filepath.Join(dataDirectory, "token")
		connectionFile := filepath.Join(dataDirectory, "connection.json")
		require.NoError(t, os.WriteFile(tokenFile, []byte("persisted-secret-token\n"), 0o600))
		require.NoError(t, os.WriteFile(connectionFile, []byte(`{"endpoint":"http://127.0.0.1:8787"}`), 0o600))

		serviceActive := false
		lingerEnabled := false
		runner := &fakeCommandRunner{}
		runner.handler = func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch command {
			case "systemctl --user show-environment":
				return CommandResult{Stdout: "HOME=" + home + "\n"}, nil
			case "systemctl --user daemon-reload":
				return CommandResult{}, nil
			case "systemctl --user enable --now orchestra.service":
				serviceActive = true
				return CommandResult{}, nil
			case "systemctl --user enable orchestra.service":
				return CommandResult{}, nil
			case "systemctl --user restart orchestra.service":
				serviceActive = true
				return CommandResult{}, nil
			case "systemctl --user stop orchestra.service":
				serviceActive = false
				return CommandResult{}, nil
			case "systemctl --user disable orchestra.service":
				return CommandResult{}, nil
			case "systemctl --user is-active orchestra.service":
				if serviceActive {
					return CommandResult{Stdout: "active\n"}, nil
				}
				return CommandResult{Stdout: "inactive\n", ExitCode: 3}, errors.New("exit status 3")
			case "loginctl show-user alice -p Linger --value":
				if lingerEnabled {
					return CommandResult{Stdout: "yes\n"}, nil
				}
				return CommandResult{Stdout: "no\n"}, nil
			default:
				return CommandResult{Stderr: "unexpected command: " + command, ExitCode: 1}, fmt.Errorf("unexpected command: %s", command)
			}
		}

		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{
				"HOME":            home,
				"XDG_CONFIG_HOME": xdgConfig,
				"USER":            "alice",
				"ORCHESTRA_TOKEN": "should-never-appear-in-unit",
			}),
			LookPath:       func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:     runner.run,
			ExecutablePath: func() (string, error) { return binaryPath, nil },
		})

		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join(xdgConfig, "systemd", "user", "orchestra.service"), unitPath)

		// Status before install -> not-installed.
		status, err := manager.Status(t.Context())
		require.NoError(t, err)
		assert.False(t, status.Installed)
		assert.Equal(t, StateNotInstalled, status.State)
		require.NotNil(t, status.Lingering)
		assert.False(t, *status.Lingering)
		assert.Equal(t, "loginctl enable-linger alice", status.LingeringHint)

		// Uninstall before install -> not installed, no error.
		uninstallBefore, err := manager.Uninstall(t.Context())
		require.NoError(t, err)
		assert.False(t, uninstallBefore.Installed)
		assert.False(t, uninstallBefore.Removed)

		// Initial install.
		runner.recorded = nil
		installResult, err := manager.Install(t.Context(), Spec{
			Mode:      ModeMaster,
			Arguments: []string{"--listen", "127.0.0.1:8787"},
		})
		require.NoError(t, err)
		assert.True(t, installResult.Changed)
		assert.False(t, installResult.Restarted)
		assert.Equal(t, ModeMaster, installResult.Mode)
		assert.Equal(t, unitPath, installResult.UnitPath)
		assert.Empty(t, installResult.Warnings)
		require.NotNil(t, installResult.Lingering)
		assert.False(t, *installResult.Lingering)
		assert.Equal(t, "loginctl enable-linger alice", installResult.LingeringHint)

		// Never runs loginctl enable-linger.
		for _, executed := range runner.commands() {
			assert.NotContains(t, executed, "enable-linger")
		}

		// File mode is 0644 and contains no token.
		info, err := os.Stat(unitPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		firstContent, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.NotContains(t, string(firstContent), "should-never-appear-in-unit")

		// Status -> running.
		lingerEnabled = true
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateRunning, status.State)
		assert.Equal(t, ModeMaster, status.Mode)
		assert.Equal(t, binaryPath, status.BinaryPath)
		require.NotNil(t, status.Lingering)
		assert.True(t, *status.Lingering)
		assert.Empty(t, status.LingeringHint)

		// Re-install unchanged -> byte-identical, no rewrite, no restart.
		pastTime := time.Now().Add(-10 * time.Second).Truncate(time.Second)
		require.NoError(t, os.Chtimes(unitPath, pastTime, pastTime))
		runner.recorded = nil
		reinstallSame, err := manager.Install(t.Context(), Spec{
			Mode:      ModeMaster,
			Arguments: []string{"--listen", "127.0.0.1:8787"},
		})
		require.NoError(t, err)
		assert.False(t, reinstallSame.Changed)
		assert.False(t, reinstallSame.Restarted)
		secondContent, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, firstContent, secondContent)
		statAfterSame, err := os.Stat(unitPath)
		require.NoError(t, err)
		assert.Equal(t, pastTime, statAfterSame.ModTime().Truncate(time.Second))
		assert.Contains(t, runner.commands(), "systemctl --user enable --now orchestra.service")

		// Re-install with changed arguments (relay mode) -> rewrites and restarts.
		runner.recorded = nil
		reinstallChanged, err := manager.Install(t.Context(), Spec{
			Mode:      ModeRelay,
			Arguments: []string{"--listen", "127.0.0.1:9090"},
		})
		require.NoError(t, err)
		assert.True(t, reinstallChanged.Changed)
		assert.True(t, reinstallChanged.Restarted)
		assert.Equal(t, ModeRelay, reinstallChanged.Mode)
		assert.Equal(t, []string{
			"systemctl --user show-environment",
			"systemctl --user daemon-reload",
			"systemctl --user enable orchestra.service",
			"systemctl --user restart orchestra.service",
			"loginctl show-user alice -p Linger --value",
		}, runner.commands())

		// Status when stopped.
		serviceActive = false
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateStopped, status.State)
		assert.Equal(t, ModeRelay, status.Mode)
		assert.Equal(t, "inactive", status.Detail)

		// Status when binary disappears -> binary-missing.
		require.NoError(t, os.Remove(binaryPath))
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateBinaryMissing, status.State)
		assert.Equal(t, binaryPath, status.BinaryPath)

		// Uninstall removes only the unit and preserves data, token, connection.json.
		runner.recorded = nil
		uninstallResult, err := manager.Uninstall(t.Context())
		require.NoError(t, err)
		assert.True(t, uninstallResult.Installed)
		assert.True(t, uninstallResult.Removed)
		assert.Equal(t, ModeRelay, uninstallResult.Mode)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		tokenBytes, err := os.ReadFile(tokenFile)
		require.NoError(t, err)
		assert.Equal(t, "persisted-secret-token\n", string(tokenBytes))
		connBytes, err := os.ReadFile(connectionFile)
		require.NoError(t, err)
		assert.JSONEq(t, `{"endpoint":"http://127.0.0.1:8787"}`, string(connBytes))
	})

	t.Run("missing systemctl writes nothing", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(string) (string, error) { return "", errors.New("executable file not found") },
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "systemctl")

		unitPath, pathErr := manager.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("missing user session writes nothing", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{
			handler: func(_ context.Context, _ string, _ ...string) (CommandResult, error) {
				return CommandResult{Stderr: "Failed to connect to bus: No medium found", ExitCode: 1}, errors.New("exit status 1")
			},
		}
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no systemd user service manager session")
		assert.Contains(t, err.Error(), "Failed to connect to bus")

		unitPath, pathErr := manager.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("foreign unit refuses install uninstall and status without modifying file", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{}
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})

		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		foreignContent := "[Unit]\nDescription=Custom Handcrafted Unit\n"
		require.NoError(t, os.MkdirAll(filepath.Dir(unitPath), 0o755))
		require.NoError(t, os.WriteFile(unitPath, []byte(foreignContent), 0o644))

		_, err = manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.ErrorIs(t, err, ErrForeignUnit)
		gotContent, readErr := os.ReadFile(unitPath)
		require.NoError(t, readErr)
		assert.Equal(t, foreignContent, string(gotContent))

		_, err = manager.Uninstall(t.Context())
		require.ErrorIs(t, err, ErrForeignUnit)
		gotContent, readErr = os.ReadFile(unitPath)
		require.NoError(t, readErr)
		assert.Equal(t, foreignContent, string(gotContent))

		_, err = manager.Status(t.Context())
		require.ErrorIs(t, err, ErrForeignUnit)
	})

	t.Run("enable failure leaves unit in place and status reports installed stopped", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{
			handler: func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
				command := name + " " + strings.Join(arguments, " ")
				switch command {
				case "systemctl --user show-environment", "systemctl --user daemon-reload":
					return CommandResult{}, nil
				case "systemctl --user enable --now orchestra.service":
					return CommandResult{Stderr: "Job for orchestra.service failed", ExitCode: 1}, errors.New("exit status 1")
				case "systemctl --user is-active orchestra.service":
					return CommandResult{Stdout: "failed\n", ExitCode: 3}, errors.New("exit status 3")
				default:
					return CommandResult{}, nil
				}
			},
		}
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home, "USER": "alice"}),
			LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Job for orchestra.service failed")

		unitPath, pathErr := manager.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.NoError(t, statErr)

		status, statusErr := manager.Status(t.Context())
		require.NoError(t, statusErr)
		assert.True(t, status.Installed)
		assert.Equal(t, StateStopped, status.State)
		assert.Equal(t, "failed", status.Detail)
	})

	t.Run("binary resolution failure writes nothing", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		runner := &fakeCommandRunner{}
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return "", errors.New("procfs unavailable") },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "procfs unavailable")

		unitPath, pathErr := manager.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("failed changed reinstall restores previous unit so retry restarts with new config", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))

		failReloadOnce := false
		restarted := false
		runner := &fakeCommandRunner{}
		runner.handler = func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch command {
			case "systemctl --user show-environment", "systemctl --user enable orchestra.service",
				"systemctl --user enable --now orchestra.service":
				return CommandResult{}, nil
			case "systemctl --user daemon-reload":
				if failReloadOnce {
					failReloadOnce = false
					return CommandResult{Stderr: "transient daemon-reload failure", ExitCode: 1}, errors.New("exit status 1")
				}
				return CommandResult{}, nil
			case "systemctl --user restart orchestra.service":
				restarted = true
				return CommandResult{}, nil
			case "loginctl show-user alice -p Linger --value":
				return CommandResult{Stdout: "yes\n"}, nil
			default:
				return CommandResult{}, nil
			}
		}

		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home, "USER": "alice"}),
			LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.NoError(t, err)
		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		originalUnit, err := os.ReadFile(unitPath)
		require.NoError(t, err)

		// Attempt update to relay mode while daemon-reload fails.
		failReloadOnce = true
		_, err = manager.Install(t.Context(), Spec{Mode: ModeRelay})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "restored previous unit")

		// Previous unit must be restored on disk so retry does not skip restart.
		afterFailUnit, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, originalUnit, afterFailUnit)
		assert.False(t, restarted)

		// Retrying the same update now takes the changed path and restarts.
		retryResult, err := manager.Install(t.Context(), Spec{Mode: ModeRelay})
		require.NoError(t, err)
		assert.True(t, retryResult.Changed)
		assert.True(t, retryResult.Restarted)
		assert.True(t, restarted)
		assert.Equal(t, ModeRelay, retryResult.Mode)
	})

	t.Run("versioned binary path emits warning and linger directory fallback works", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		lingerDirectory := filepath.Join(root, "linger")
		require.NoError(t, os.MkdirAll(lingerDirectory, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(lingerDirectory, "alice"), nil, 0o644))
		binaryPath := writeFakeBinary(t, filepath.Join(root, "Caskroom", "orchestra", "0.4.2", "orchestra"))

		runner := &fakeCommandRunner{}
		manager := NewSystemdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home, "USER": "alice"}),
			LookPath: func(name string) (string, error) {
				if name == "loginctl" {
					return "", errors.New("not found")
				}
				return "/usr/bin/" + name, nil
			},
			RunCommand:      runner.run,
			ExecutablePath:  func() (string, error) { return binaryPath, nil },
			LingerDirectory: lingerDirectory,
		})

		result, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.NoError(t, err)
		require.Len(t, result.Warnings, 1)
		assert.Contains(t, result.Warnings[0], "version-specific directory segment")
		require.NotNil(t, result.Lingering)
		assert.True(t, *result.Lingering)
		assert.Empty(t, result.LingeringHint)
	})
}

func TestLaunchdLifecycleIdempotencyAndFailClosed(t *testing.T) {
	t.Parallel()

	t.Run("install idempotent reinstall changed reinstall status and uninstall preserve data", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		binaryPath := writeFakeBinary(t, filepath.Join(root, "Caskroom", "orchestra", "0.4.2", "orchestra"))

		dataDirectory := filepath.Join(home, "Library", "Application Support", "orchestra", "master")
		require.NoError(t, os.MkdirAll(dataDirectory, 0o700))
		tokenFile := filepath.Join(dataDirectory, "token")
		require.NoError(t, os.WriteFile(tokenFile, []byte("macos-token\n"), 0o600))

		loaded := false
		running := false
		runner := &fakeCommandRunner{}
		runner.handler = func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch {
			case command == "launchctl print gui/501":
				return CommandResult{Stdout: "gui/501 = {\n}\n"}, nil
			case command == "launchctl print gui/501/games.cafecito.orchestra":
				if !loaded {
					return CommandResult{Stderr: "Could not find service", ExitCode: 113}, errors.New("exit status 113")
				}
				state := "not running"
				if running {
					state = "running"
				}
				return CommandResult{Stdout: "gui/501/games.cafecito.orchestra = {\n\tstate = " + state + "\n}\n"}, nil
			case command == "launchctl enable gui/501/games.cafecito.orchestra":
				return CommandResult{}, nil
			case strings.HasPrefix(command, "launchctl bootstrap gui/501 "):
				loaded = true
				running = true
				return CommandResult{}, nil
			case command == "launchctl kickstart gui/501/games.cafecito.orchestra":
				running = true
				return CommandResult{}, nil
			case command == "launchctl bootout gui/501/games.cafecito.orchestra":
				loaded = false
				running = false
				return CommandResult{}, nil
			default:
				return CommandResult{Stderr: "unexpected command: " + command, ExitCode: 1}, fmt.Errorf("unexpected command: %s", command)
			}
		}

		manager := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{
				"HOME":            home,
				"ORCHESTRA_TOKEN": "should-never-appear-in-plist",
			}),
			LookPath:       func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand:     runner.run,
			ExecutablePath: func() (string, error) { return binaryPath, nil },
			UserID:         func() int { return 501 },
		})

		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join(home, "Library", "LaunchAgents", "games.cafecito.orchestra.plist"), unitPath)

		// Status before install.
		status, err := manager.Status(t.Context())
		require.NoError(t, err)
		assert.False(t, status.Installed)
		assert.Equal(t, StateNotInstalled, status.State)

		// Uninstall before install -> not installed, nil error.
		uninstallBefore, err := manager.Uninstall(t.Context())
		require.NoError(t, err)
		assert.False(t, uninstallBefore.Installed)
		assert.False(t, uninstallBefore.Removed)

		// Initial install.
		runner.recorded = nil
		installResult, err := manager.Install(t.Context(), Spec{
			Mode:      ModeMaster,
			Arguments: []string{"--listen", "127.0.0.1:8787"},
		})
		require.NoError(t, err)
		assert.True(t, installResult.Changed)
		assert.False(t, installResult.Restarted)
		assert.Equal(t, filepath.Join(home, "Library", "Application Support", "orchestra", "orchestra.log"), installResult.LogPath)
		require.Len(t, installResult.Warnings, 1)
		assert.Contains(t, installResult.Warnings[0], "version-specific directory segment")

		info, err := os.Stat(unitPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		firstContent, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.NotContains(t, string(firstContent), "should-never-appear-in-plist")

		// Status -> running.
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateRunning, status.State)
		assert.Equal(t, ModeMaster, status.Mode)
		assert.Equal(t, binaryPath, status.BinaryPath)

		// Unchanged reinstall while running -> byte-identical, no rewrite, no bootstrap/kickstart.
		runner.recorded = nil
		reinstallSame, err := manager.Install(t.Context(), Spec{
			Mode:      ModeMaster,
			Arguments: []string{"--listen", "127.0.0.1:8787"},
		})
		require.NoError(t, err)
		assert.False(t, reinstallSame.Changed)
		assert.False(t, reinstallSame.Restarted)
		secondContent, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, firstContent, secondContent)
		assert.Equal(t, []string{
			"launchctl print gui/501",
			"launchctl print gui/501/games.cafecito.orchestra",
		}, runner.commands())

		// Unchanged reinstall when loaded but stopped -> kickstarts without rewriting.
		running = false
		runner.recorded = nil
		reinstallStopped, err := manager.Install(t.Context(), Spec{
			Mode:      ModeMaster,
			Arguments: []string{"--listen", "127.0.0.1:8787"},
		})
		require.NoError(t, err)
		assert.False(t, reinstallStopped.Changed)
		assert.Contains(t, runner.commands(), "launchctl kickstart gui/501/games.cafecito.orchestra")

		// Changed reinstall -> rewrites, bootout + enable + bootstrap.
		runner.recorded = nil
		reinstallChanged, err := manager.Install(t.Context(), Spec{
			Mode:      ModeRelay,
			Arguments: []string{"--listen", "127.0.0.1:9090"},
		})
		require.NoError(t, err)
		assert.True(t, reinstallChanged.Changed)
		assert.True(t, reinstallChanged.Restarted)
		assert.Equal(t, []string{
			"launchctl print gui/501",
			"launchctl print gui/501/games.cafecito.orchestra",
			"launchctl bootout gui/501/games.cafecito.orchestra",
			"launchctl enable gui/501/games.cafecito.orchestra",
			"launchctl bootstrap gui/501 " + unitPath,
		}, runner.commands())

		// Status when stopped.
		running = false
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateStopped, status.State)
		assert.Equal(t, "not running", status.Detail)

		// Status when binary missing.
		require.NoError(t, os.Remove(binaryPath))
		status, err = manager.Status(t.Context())
		require.NoError(t, err)
		assert.True(t, status.Installed)
		assert.Equal(t, StateBinaryMissing, status.State)
		assert.Equal(t, binaryPath, status.BinaryPath)

		// Uninstall removes plist, boots out service, preserves token.
		uninstallResult, err := manager.Uninstall(t.Context())
		require.NoError(t, err)
		assert.True(t, uninstallResult.Installed)
		assert.True(t, uninstallResult.Removed)
		assert.Equal(t, ModeRelay, uninstallResult.Mode)
		assert.False(t, loaded)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		tokenBytes, err := os.ReadFile(tokenFile)
		require.NoError(t, err)
		assert.Equal(t, "macos-token\n", string(tokenBytes))
	})

	t.Run("missing launchctl or gui session writes nothing", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))

		missingLaunchctl := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(string) (string, error) { return "", errors.New("not found") },
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
		})
		_, err := missingLaunchctl.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "launchctl")

		unitPath, pathErr := missingLaunchctl.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)

		noSession := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand: func(_ context.Context, _ string, _ ...string) (CommandResult, error) {
				return CommandResult{Stderr: "Could not find domain for gui/501", ExitCode: 113}, errors.New("exit status 113")
			},
			ExecutablePath: func() (string, error) { return binaryPath, nil },
			UserID:         func() int { return 501 },
		})
		_, err = noSession.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no launchd user session")
		_, statErr = os.Stat(unitPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("foreign plist refused and untouched on install uninstall status", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{}
		manager := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
			UserID:            func() int { return 501 },
		})

		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		foreignContent := `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict></dict></plist>`
		require.NoError(t, os.MkdirAll(filepath.Dir(unitPath), 0o755))
		require.NoError(t, os.WriteFile(unitPath, []byte(foreignContent), 0o644))

		_, err = manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.ErrorIs(t, err, ErrForeignUnit)
		got, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, foreignContent, string(got))

		_, err = manager.Uninstall(t.Context())
		require.ErrorIs(t, err, ErrForeignUnit)
		got, err = os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, foreignContent, string(got))

		_, err = manager.Status(t.Context())
		require.ErrorIs(t, err, ErrForeignUnit)
	})

	t.Run("failed bootout restores previous plist so retry applies update", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))

		failBootoutOnce := false
		bootstrapped := 0
		runner := &fakeCommandRunner{}
		runner.handler = func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch {
			case command == "launchctl print gui/501":
				return CommandResult{}, nil
			case command == "launchctl print gui/501/games.cafecito.orchestra":
				return CommandResult{Stdout: "\tstate = running\n"}, nil
			case command == "launchctl bootout gui/501/games.cafecito.orchestra":
				if failBootoutOnce {
					failBootoutOnce = false
					return CommandResult{Stderr: "Boot-out failed: 5", ExitCode: 5}, errors.New("exit status 5")
				}
				return CommandResult{}, nil
			case command == "launchctl enable gui/501/games.cafecito.orchestra":
				return CommandResult{}, nil
			case strings.HasPrefix(command, "launchctl bootstrap gui/501 "):
				bootstrapped++
				return CommandResult{}, nil
			default:
				return CommandResult{}, nil
			}
		}

		manager := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
			UserID:            func() int { return 501 },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.NoError(t, err)
		unitPath, err := manager.UnitPath()
		require.NoError(t, err)
		originalPlist, err := os.ReadFile(unitPath)
		require.NoError(t, err)

		failBootoutOnce = true
		_, err = manager.Install(t.Context(), Spec{Mode: ModeRelay})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "restored previous plist")

		afterFailPlist, err := os.ReadFile(unitPath)
		require.NoError(t, err)
		assert.Equal(t, originalPlist, afterFailPlist)
		assert.Equal(t, 1, bootstrapped)

		retryResult, err := manager.Install(t.Context(), Spec{Mode: ModeRelay})
		require.NoError(t, err)
		assert.True(t, retryResult.Changed)
		assert.True(t, retryResult.Restarted)
		assert.Equal(t, 2, bootstrapped)
	})

	t.Run("uninstall propagates launchctl print cancellation and preserves plist", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{}
		failPrintCanceled := false
		runner.handler = func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch command {
			case "launchctl print gui/501":
				return CommandResult{}, nil
			case "launchctl print gui/501/games.cafecito.orchestra":
				if failPrintCanceled {
					return CommandResult{ExitCode: -1}, context.Canceled
				}
				return CommandResult{Stdout: "\tstate = running\n"}, nil
			default:
				return CommandResult{}, nil
			}
		}

		manager := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
			UserID:            func() int { return 501 },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.NoError(t, err)
		unitPath, err := manager.UnitPath()
		require.NoError(t, err)

		failPrintCanceled = true
		_, err = manager.Uninstall(t.Context())
		require.ErrorIs(t, err, context.Canceled)

		// Plist must remain intact because the running job could not be inspected or stopped.
		_, statErr := os.Stat(unitPath)
		require.NoError(t, statErr)

		// Status also propagates non-not-found inspection errors.
		_, err = manager.Status(t.Context())
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("bootstrap failure leaves plist in place and status reports installed stopped", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		binaryPath := writeFakeBinary(t, filepath.Join(home, "bin", "orchestra"))
		runner := &fakeCommandRunner{
			handler: func(_ context.Context, name string, arguments ...string) (CommandResult, error) {
				command := name + " " + strings.Join(arguments, " ")
				switch {
				case command == "launchctl print gui/501":
					return CommandResult{}, nil
				case command == "launchctl enable gui/501/games.cafecito.orchestra":
					return CommandResult{}, nil
				case strings.HasPrefix(command, "launchctl bootstrap gui/501 "):
					return CommandResult{Stderr: "Bootstrap failed: 5: Input/output error", ExitCode: 5}, errors.New("exit status 5")
				case command == "launchctl print gui/501/games.cafecito.orchestra":
					return CommandResult{Stderr: "Could not find service", ExitCode: 113}, errors.New("exit status 113")
				default:
					return CommandResult{}, nil
				}
			},
		}
		manager := NewLaunchdManager(Options{
			LookupEnvironment: mapLookup(map[string]string{"HOME": home}),
			LookPath:          func(name string) (string, error) { return "/bin/" + name, nil },
			RunCommand:        runner.run,
			ExecutablePath:    func() (string, error) { return binaryPath, nil },
			UserID:            func() int { return 501 },
		})

		_, err := manager.Install(t.Context(), Spec{Mode: ModeMaster})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Bootstrap failed: 5: Input/output error")

		unitPath, pathErr := manager.UnitPath()
		require.NoError(t, pathErr)
		_, statErr := os.Stat(unitPath)
		require.NoError(t, statErr)

		status, statusErr := manager.Status(t.Context())
		require.NoError(t, statusErr)
		assert.True(t, status.Installed)
		assert.Equal(t, StateStopped, status.State)
	})
}
