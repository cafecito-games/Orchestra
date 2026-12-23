package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"text/tabwriter"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

type mcpConnectionSummary struct {
	ConnectionFile string `json:"connectionFile"`
	Source         string `json:"source,omitempty"`
	Discovered     bool   `json:"discovered"`
	Endpoint       string `json:"endpoint,omitempty"`
	AuthMode       string `json:"authMode,omitempty"`
	HasToken       bool   `json:"hasToken"`
	MasterPID      int    `json:"masterPid,omitempty"`
	UpdatedAt      string `json:"updatedAt,omitempty"`
	Reachable      bool   `json:"reachable"`
	ReachableError string `json:"reachableError,omitempty"`
}

type mcpStatusReport struct {
	Connection mcpConnectionSummary          `json:"connection"`
	Harnesses  []localstate.HarnessMCPStatus `json:"harnesses"`
}

func runMCPInstall(
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mcp install", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	var harnessTargets repeatedStringValues
	flagSet.Var(&harnessTargets, "harness", "Target harness: all, antigravity, claude, codex, or opencode (repeatable)")
	binaryPath := flagSet.String("binary", "", "Explicit path to the orchestra binary (defaults to current executable)")
	mailName := flagSet.String("name", "", "Optional fixed agent mail handle passed to `orchestra mcp --name`")
	checkpointHook := flagSet.Bool("checkpoint-hook", false, "Install opt-in inbox checkpoint hooks or plugins for supported harnesses (Antigravity, Codex, Claude Code, and OpenCode)")
	dryRun := flagSet.Bool("dry-run", false, "Preview configuration changes without modifying files")
	asJSON := flagSet.Bool("json", false, "Format result as JSON")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra mcp install: unexpected arguments: %s\n", strings.Join(flagSet.Args(), " "))
		return 2
	}

	results, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           harnessTargets,
		BinaryPath:        *binaryPath,
		MailName:          *mailName,
		CheckpointHook:    *checkpointHook,
		DryRun:            *dryRun,
		LookupEnvironment: lookupEnvironment,
		LookPath:          exec.LookPath,
	})
	if err != nil {
		fmt.Fprintf(standardError, "orchestra mcp install: %v\n", err)
		return 1
	}

	connectionFile := localstate.ResolveConnectionFilePath(lookupEnvironment)
	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, map[string]any{
			"dryRun":         *dryRun,
			"checkpointHook": *checkpointHook,
			"connectionFile": connectionFile,
			"harnesses":      results,
		})
	}

	table := tabwriter.NewWriter(standardOutput, 0, 0, 2, ' ', 0)
	if *checkpointHook {
		fmt.Fprintln(table, "HARNESS\tACTION\tCONFIG\tCHECKPOINT HOOK\tHOOK CONFIG")
	} else {
		fmt.Fprintln(table, "HARNESS\tACTION\tCONFIG")
	}
	configuredCount := 0
	var hookNotes []string
	for _, entry := range results {
		if entry.Action == "configured" || entry.Action == "unchanged" || entry.Action == "would-configure" {
			configuredCount++
		}
		if *checkpointHook {
			hookAction := "-"
			hookPath := "-"
			if entry.CheckpointHook != nil {
				if entry.CheckpointHook.Action != "" {
					hookAction = entry.CheckpointHook.Action
				}
				if entry.CheckpointHook.ConfigPath != "" {
					hookPath = entry.CheckpointHook.ConfigPath
				}
				if entry.CheckpointHook.Reason != "" {
					hookNotes = append(hookNotes, fmt.Sprintf("%s: %s", entry.Label, entry.CheckpointHook.Reason))
				}
				if entry.CheckpointHook.Notice != "" {
					hookNotes = append(hookNotes, fmt.Sprintf("%s: %s", entry.Label, entry.CheckpointHook.Notice))
				}
			}
			fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", entry.Label, entry.Action, entry.ConfigPath, hookAction, hookPath)
		} else {
			fmt.Fprintf(table, "%s\t%s\t%s\n", entry.Label, entry.Action, entry.ConfigPath)
		}
	}
	_ = table.Flush()

	if configuredCount == 0 {
		fmt.Fprintln(standardOutput, "\nNo installed coding harnesses were auto-detected. Pass --harness <antigravity|claude|codex|opencode> to create a config file explicitly.")
	} else {
		if connectionFile != "" {
			fmt.Fprintf(standardOutput, "\nAuto-discovery state file: %s\n", connectionFile)
		}
		fmt.Fprintln(standardOutput, "Harness configs contain no static endpoints or tokens; starting or restarting `orchestra master` updates discovery automatically.")
		for _, note := range hookNotes {
			fmt.Fprintln(standardOutput, note)
		}
	}
	return 0
}

func runMCPUninstall(
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mcp uninstall", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	var harnessTargets repeatedStringValues
	flagSet.Var(&harnessTargets, "harness", "Target harness: all, antigravity, claude, codex, or opencode (repeatable)")
	dryRun := flagSet.Bool("dry-run", false, "Preview configuration removals without modifying files")
	asJSON := flagSet.Bool("json", false, "Format result as JSON")

	if err := flagSet.Parse(normalizeFlagOrder(flagSet, arguments)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra mcp uninstall: unexpected arguments: %s\n", strings.Join(flagSet.Args(), " "))
		return 2
	}

	results, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           harnessTargets,
		DryRun:            *dryRun,
		LookupEnvironment: lookupEnvironment,
		LookPath:          exec.LookPath,
	})
	if err != nil {
		fmt.Fprintf(standardError, "orchestra mcp uninstall: %v\n", err)
		return 1
	}

	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, map[string]any{
			"dryRun":    *dryRun,
			"harnesses": results,
		})
	}

	if len(results) == 0 {
		fmt.Fprintln(standardOutput, "No Orchestra MCP entries were present in local harness configs.")
		return 0
	}

	table := tabwriter.NewWriter(standardOutput, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "HARNESS\tACTION\tCONFIG\tCHECKPOINT HOOK")
	var uninstallNotes []string
	for _, entry := range results {
		hookAction := "-"
		if entry.CheckpointHook != nil && entry.CheckpointHook.Action != "" {
			hookAction = entry.CheckpointHook.Action
		}
		if entry.CheckpointHook != nil && entry.CheckpointHook.Notice != "" {
			uninstallNotes = append(uninstallNotes, fmt.Sprintf("%s: %s", entry.Label, entry.CheckpointHook.Notice))
		}
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", entry.Label, entry.Action, entry.ConfigPath, hookAction)
	}
	_ = table.Flush()
	for _, note := range uninstallNotes {
		fmt.Fprintln(standardOutput, note)
	}
	return 0
}

func runMCPStatus(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	flagSet := flag.NewFlagSet("orchestra mcp status", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	asJSON := flagSet.Bool("json", false, "Format status report as JSON")

	if err := flagSet.Parse(arguments); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra mcp status: unexpected arguments: %s\n", strings.Join(flagSet.Args(), " "))
		return 2
	}

	statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnvironment, exec.LookPath)
	if err != nil {
		fmt.Fprintf(standardError, "orchestra mcp status: %v\n", err)
		return 1
	}

	connectionFile := localstate.ResolveConnectionFilePath(lookupEnvironment)
	summary := mcpConnectionSummary{
		ConnectionFile: connectionFile,
	}
	if connectionFile != "" {
		fallbackConnectionFile := localstate.ResolveLegacyHomeConnectionFilePath(lookupEnvironment)
		if discovered, activeFile, found, readErr := localstate.ResolveActiveConnectionStateWithFallback(connectionFile, fallbackConnectionFile); readErr == nil && found {
			summary.ConnectionFile = activeFile
			summary.Source = discovered.Source
			summary.Discovered = true
			summary.Endpoint = discovered.Endpoint
			summary.AuthMode = discovered.AuthMode
			summary.HasToken = strings.TrimSpace(discovered.Token) != ""
			if discovered.Source != localstate.ConnectionSourceSlave {
				summary.MasterPID = discovered.ProcessID
			}
			summary.UpdatedAt = discovered.UpdatedAt
			if strings.TrimSpace(discovered.Endpoint) != "" {
				if dialErr := dialMasterEndpoint(operationContext, discovered.Endpoint); dialErr == nil {
					summary.Reachable = true
				} else {
					summary.ReachableError = dialErr.Error()
				}
			}
		}
	}

	report := mcpStatusReport{
		Connection: summary,
		Harnesses:  statuses,
	}
	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, report)
	}

	if summary.ConnectionFile != "" {
		if summary.Discovered {
			reachability := "offline"
			if summary.Reachable {
				reachability = "online"
			}
			authSummary := "token=none"
			if strings.EqualFold(summary.AuthMode, "tailscale") && !summary.HasToken {
				authSummary = "auth=tailscale"
			} else if summary.HasToken {
				authSummary = "token=present"
			}
			sourceSuffix := ""
			if summary.Source == localstate.ConnectionSourceSlave {
				sourceSuffix = ", source=slave"
			}
			fmt.Fprintf(
				standardOutput,
				"Master discovery: %s (endpoint=%s, %s%s, state=%s, file=%s)\n\n",
				reachability,
				summary.Endpoint,
				authSummary,
				sourceSuffix,
				reachability,
				summary.ConnectionFile,
			)
		} else {
			fmt.Fprintf(standardOutput, "Master discovery: not initialized yet (will be written to %s when `orchestra master` starts)\n\n", summary.ConnectionFile)
		}
	}

	table := tabwriter.NewWriter(standardOutput, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "HARNESS\tDETECTED\tMCP CONFIGURED\tCHECKPOINT HOOK\tINVOCATION\tCONFIG")
	for _, entry := range statuses {
		detectedLabel := "no"
		if entry.Detected {
			detectedLabel = "yes"
		}
		configuredLabel := "no"
		invocation := "-"
		if entry.Configured {
			configuredLabel = "yes"
			invocation = strings.TrimSpace(entry.Command + " " + strings.Join(entry.Arguments, " "))
		}
		hookLabel := "unavailable"
		if entry.CheckpointHook != nil && entry.CheckpointHook.Supported {
			if entry.CheckpointHook.Configured {
				hookLabel = "configured"
			} else {
				hookLabel = "not-configured"
			}
		}
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\n", entry.Label, detectedLabel, configuredLabel, hookLabel, invocation, entry.ConfigPath)
	}
	_ = table.Flush()
	return 0
}
