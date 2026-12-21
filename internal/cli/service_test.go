package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/service"
)

func TestCLIServiceUsageAndValidation(t *testing.T) {
	t.Parallel()

	noEnvironment := func(string) (string, bool) { return "", false }

	t.Run("top-level help lists service", func(t *testing.T) {
		t.Parallel()
		var stdout, stderr bytes.Buffer
		exitCode := Run(t.Context(), []string{"--help"}, nil, &stdout, &stderr, noEnvironment)
		assert.Equal(t, 0, exitCode)
		assert.Contains(t, stdout.String(), "service")
	})

	t.Run("service missing or unknown subcommand returns 2", func(t *testing.T) {
		t.Parallel()
		var stdout, stderr bytes.Buffer
		exitCode := Run(t.Context(), []string{"service"}, nil, &stdout, &stderr, noEnvironment)
		assert.Equal(t, 2, exitCode)
		assert.Contains(t, stderr.String(), "orchestra service <install|uninstall|status>")

		stdout.Reset()
		stderr.Reset()
		exitCode = Run(t.Context(), []string{"service", "restart"}, nil, &stdout, &stderr, noEnvironment)
		assert.Equal(t, 2, exitCode)
		assert.Contains(t, stderr.String(), "unknown subcommand")
	})

	t.Run("service help and install help return 0", func(t *testing.T) {
		t.Parallel()
		var stdout, stderr bytes.Buffer
		exitCode := Run(t.Context(), []string{"service", "--help"}, nil, &stdout, &stderr, noEnvironment)
		assert.Equal(t, 0, exitCode)
		assert.Contains(t, stdout.String(), "orchestra service <install|uninstall|status>")

		stdout.Reset()
		stderr.Reset()
		exitCode = Run(t.Context(), []string{"service", "install", "--help"}, nil, &stdout, &stderr, noEnvironment)
		assert.Equal(t, 0, exitCode)
		assert.Contains(t, stdout.String(), "--mode")
		assert.Contains(t, stdout.String(), "--token")
	})

	t.Run("install rejects invalid mode secret flags and invalid pass-through flags before manager runs", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		env := func(key string) (string, bool) {
			if key == "HOME" {
				return home, true
			}
			return "", false
		}
		manager := service.NewUnsupportedManager("never-reached")

		cases := []struct {
			name        string
			arguments   []string
			expectError string
		}{
			{
				name:        "invalid mode",
				arguments:   []string{"install", "--mode", "slave"},
				expectError: "invalid service mode",
			},
			{
				name:        "positional without double dash",
				arguments:   []string{"install", "extra"},
				expectError: "unexpected arguments",
			},
			{
				name:        "token flag refused",
				arguments:   []string{"install", "--", "--token", "secret-abc"},
				expectError: "flag --token cannot be passed",
			},
			{
				name:        "unknown server flag refused",
				arguments:   []string{"install", "--", "--no-such-flag"},
				expectError: "no-such-flag",
			},
			{
				name:        "relay rejects master-only flag",
				arguments:   []string{"install", "--mode", "relay", "--", "--with-local-worker"},
				expectError: "--with-local-worker is unavailable in relay mode",
			},
		}

		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				t.Parallel()
				var stdout, stderr bytes.Buffer
				exitCode := runServiceWithManager(t.Context(), testCase.arguments, &stdout, &stderr, env, manager)
				assert.Equal(t, 2, exitCode)
				assert.Contains(t, stderr.String(), testCase.expectError)
				assert.NotContains(t, stderr.String(), "secret-abc")
			})
		}
	})
}

func TestCLIServiceInstallStatusUninstallFlow(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	home := filepath.Join(root, "home")
	binaryPath := filepath.Join(root, "Caskroom", "orchestra", "0.4.2", "orchestra")
	require.NoError(t, os.MkdirAll(filepath.Dir(binaryPath), 0o755))
	require.NoError(t, os.WriteFile(binaryPath, []byte("#!/bin/sh\n"), 0o755))

	env := func(key string) (string, bool) {
		switch key {
		case "HOME":
			return home, true
		case "USER":
			return "alice", true
		default:
			return "", false
		}
	}

	active := false
	manager := service.NewSystemdManager(service.Options{
		LookupEnvironment: env,
		LookPath:          func(name string) (string, error) { return "/usr/bin/" + name, nil },
		ExecutablePath:    func() (string, error) { return binaryPath, nil },
		RunCommand: func(_ context.Context, name string, arguments ...string) (service.CommandResult, error) {
			command := name + " " + strings.Join(arguments, " ")
			switch command {
			case "systemctl --user show-environment", "systemctl --user daemon-reload",
				"systemctl --user enable orchestra.service", "systemctl --user disable orchestra.service":
				return service.CommandResult{}, nil
			case "systemctl --user enable --now orchestra.service", "systemctl --user restart orchestra.service":
				active = true
				return service.CommandResult{}, nil
			case "systemctl --user stop orchestra.service":
				active = false
				return service.CommandResult{}, nil
			case "systemctl --user is-active orchestra.service":
				if active {
					return service.CommandResult{Stdout: "active\n"}, nil
				}
				return service.CommandResult{Stdout: "inactive\n", ExitCode: 3}, errors.New("exit status 3")
			case "loginctl show-user alice -p Linger --value":
				return service.CommandResult{Stdout: "no\n"}, nil
			default:
				return service.CommandResult{Stderr: "unexpected: " + command, ExitCode: 1}, errors.New("unexpected")
			}
		},
	})

	// Uninstall when not installed -> exit 0.
	var stdout, stderr bytes.Buffer
	exitCode := runServiceWithManager(t.Context(), []string{"uninstall"}, &stdout, &stderr, env, manager)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "not installed")

	// Install in text mode with pass-through args containing spaces.
	stdout.Reset()
	stderr.Reset()
	exitCode = runServiceWithManager(
		t.Context(),
		[]string{"install", "--mode", "relay", "--", "--listen", "127.0.0.1:9000", "--data-dir", filepath.Join(root, "my relay dir")},
		&stdout,
		&stderr,
		env,
		manager,
	)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "Installed Orchestra user service (relay).")
	assert.Contains(t, stdout.String(), "Lingering: disabled")
	assert.Contains(t, stdout.String(), "loginctl enable-linger alice")
	assert.Contains(t, stderr.String(), "Warning:")
	assert.Contains(t, stderr.String(), "version-specific directory segment")

	// Status --json -> valid JSON reporting running + relay + lingering hint.
	stdout.Reset()
	stderr.Reset()
	exitCode = runServiceWithManager(t.Context(), []string{"status", "--json"}, &stdout, &stderr, env, manager)
	assert.Equal(t, 0, exitCode)
	var statusPayload service.Status
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &statusPayload))
	assert.True(t, statusPayload.Installed)
	assert.Equal(t, service.StateRunning, statusPayload.State)
	assert.Equal(t, service.ModeRelay, statusPayload.Mode)
	require.NotNil(t, statusPayload.Lingering)
	assert.False(t, *statusPayload.Lingering)
	assert.Equal(t, "loginctl enable-linger alice", statusPayload.LingeringHint)

	// Status text when binary is missing.
	require.NoError(t, os.Remove(binaryPath))
	stdout.Reset()
	stderr.Reset()
	exitCode = runServiceWithManager(t.Context(), []string{"status"}, &stdout, &stderr, env, manager)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "Service: binary-missing (relay)")
	assert.Contains(t, stdout.String(), "(missing)")

	// Uninstall --json -> valid JSON reporting removed.
	stdout.Reset()
	stderr.Reset()
	exitCode = runServiceWithManager(t.Context(), []string{"uninstall", "--json"}, &stdout, &stderr, env, manager)
	assert.Equal(t, 0, exitCode)
	var uninstallPayload service.UninstallResult
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &uninstallPayload))
	assert.True(t, uninstallPayload.Installed)
	assert.True(t, uninstallPayload.Removed)
	assert.Equal(t, service.ModeRelay, uninstallPayload.Mode)
}

func TestCLIServiceUnsupportedPlatformReturnsError(t *testing.T) {
	t.Parallel()

	noEnvironment := func(string) (string, bool) { return "", false }
	manager := service.NewUnsupportedManager("windows")

	for _, command := range [][]string{{"install"}, {"status"}, {"uninstall"}} {
		var stdout, stderr bytes.Buffer
		exitCode := runServiceWithManager(t.Context(), command, &stdout, &stderr, noEnvironment, manager)
		assert.Equal(t, 1, exitCode)
		assert.Contains(t, stderr.String(), "windows")
	}
}
