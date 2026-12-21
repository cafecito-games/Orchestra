package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/service"
)

func runService(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	manager := service.NewManager(service.Options{
		LookupEnvironment: lookupEnvironment,
	})
	return runServiceWithManager(operationContext, arguments, standardOutput, standardError, lookupEnvironment, manager)
}

func runServiceWithManager(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
	manager service.Manager,
) int {
	if len(arguments) == 0 {
		printServiceUsage(standardError)
		return 2
	}

	switch arguments[0] {
	case "-h", "--help", "help":
		printServiceUsage(standardOutput)
		return 0
	case "install":
		return runServiceInstall(operationContext, arguments[1:], standardOutput, standardError, lookupEnvironment, manager)
	case "uninstall":
		return runServiceUninstall(operationContext, arguments[1:], standardOutput, standardError, manager)
	case "status":
		return runServiceStatus(operationContext, arguments[1:], standardOutput, standardError, manager)
	default:
		fmt.Fprintf(standardError, "orchestra service: unknown subcommand %q\n\n", arguments[0])
		printServiceUsage(standardError)
		return 2
	}
}

func printServiceUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage:
  orchestra service <install|uninstall|status> [flags]

Subcommands:
  install     Install and start the per-user Orchestra hub service (systemd on Linux, launchd on macOS)
  uninstall   Stop, disable, and remove the Orchestra-managed user service unit
  status      Report whether the Orchestra user service is installed and running

Examples:
  orchestra service install
  orchestra service install --mode relay -- --listen 127.0.0.1:8787
  orchestra service status --json
  orchestra service uninstall
`)
}

func printServiceInstallUsage(output io.Writer) {
	fmt.Fprintf(output, `Usage:
  orchestra service install [--mode master|relay] [--json] [-- <server flags>]

Flags:
  --mode string   Hub subcommand to run in the service: master or relay (default "master")
  --json          Format install result as JSON

Pass-through Flags:
  Any arguments after "--" are validated against the chosen subcommand's flag
  parser and embedded in the service unit. Secret-bearing flags such as --token
  are refused; the hub uses the 0600 token file in its data directory.
`)
}

func splitPassThroughArguments(arguments []string) ([]string, []string) {
	for index, argument := range arguments {
		if argument == "--" {
			return arguments[:index], arguments[index+1:]
		}
	}
	return arguments, nil
}

func runServiceInstall(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
	manager service.Manager,
) int {
	serviceFlags, passThrough := splitPassThroughArguments(arguments)
	if hasHelpFlag(serviceFlags) {
		printServiceInstallUsage(standardOutput)
		return 0
	}

	flagSet := flag.NewFlagSet("orchestra service install", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	modeFlag := flagSet.String("mode", string(service.ModeMaster), "Hub subcommand to run: master or relay")
	asJSON := flagSet.Bool("json", false, "Format install result as JSON")

	if err := flagSet.Parse(serviceFlags); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(
			standardError,
			"orchestra service install: unexpected arguments: %s (pass hub flags after \"--\")\n",
			strings.Join(flagSet.Args(), " "),
		)
		return 2
	}

	mode, err := service.ParseMode(*modeFlag)
	if err != nil {
		fmt.Fprintf(standardError, "orchestra service install: %v\n", err)
		return 2
	}

	if _, err := service.ValidatePassThroughArguments(mode, passThrough, lookupEnvironment); err != nil {
		fmt.Fprintf(standardError, "orchestra service install: %v\n", err)
		return 2
	}

	result, err := manager.Install(operationContext, service.Spec{
		Mode:      mode,
		Arguments: passThrough,
	})
	if err != nil {
		fmt.Fprintf(standardError, "orchestra service install: %v\n", err)
		return 1
	}

	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}

	for _, warning := range result.Warnings {
		fmt.Fprintf(standardError, "Warning: %s\n", warning)
	}

	action := "Installed"
	switch {
	case !result.Changed:
		action = "Verified"
	case result.Restarted:
		action = "Updated and restarted"
	}
	fmt.Fprintf(standardOutput, "%s Orchestra user service (%s).\n", action, result.Mode)
	fmt.Fprintf(standardOutput, "Manager: %s\n", result.Manager)
	fmt.Fprintf(standardOutput, "Unit: %s\n", result.UnitPath)
	fmt.Fprintf(standardOutput, "Binary: %s\n", result.BinaryPath)
	if result.LogPath != "" {
		fmt.Fprintf(standardOutput, "Log: %s\n", result.LogPath)
	}
	writeLingeringSummary(standardOutput, result.Lingering, result.LingeringHint)
	return 0
}

func runServiceUninstall(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	manager service.Manager,
) int {
	flagSet := flag.NewFlagSet("orchestra service uninstall", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	asJSON := flagSet.Bool("json", false, "Format uninstall result as JSON")

	if err := flagSet.Parse(arguments); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra service uninstall: unexpected arguments: %s\n", strings.Join(flagSet.Args(), " "))
		return 2
	}

	result, err := manager.Uninstall(operationContext)
	if err != nil {
		fmt.Fprintf(standardError, "orchestra service uninstall: %v\n", err)
		return 1
	}

	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, result)
	}

	if !result.Installed {
		fmt.Fprintln(standardOutput, "Orchestra user service is not installed.")
		return 0
	}

	fmt.Fprintf(standardOutput, "Uninstalled Orchestra user service (%s).\n", result.Mode)
	fmt.Fprintf(standardOutput, "Removed unit: %s\n", result.UnitPath)
	fmt.Fprintln(standardOutput, "Data directory, bearer token, and connection state were left intact.")
	return 0
}

func runServiceStatus(
	operationContext context.Context,
	arguments []string,
	standardOutput io.Writer,
	standardError io.Writer,
	manager service.Manager,
) int {
	flagSet := flag.NewFlagSet("orchestra service status", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	asJSON := flagSet.Bool("json", false, "Format status report as JSON")

	if err := flagSet.Parse(arguments); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flagSet.NArg() > 0 {
		fmt.Fprintf(standardError, "orchestra service status: unexpected arguments: %s\n", strings.Join(flagSet.Args(), " "))
		return 2
	}

	status, err := manager.Status(operationContext)
	if err != nil {
		fmt.Fprintf(standardError, "orchestra service status: %v\n", err)
		return 1
	}

	if *asJSON {
		return writePrettyJSON(standardOutput, standardError, status)
	}

	if !status.Installed {
		fmt.Fprintln(standardOutput, "Service: not installed")
		if status.Manager != "" {
			fmt.Fprintf(standardOutput, "Manager: %s\n", status.Manager)
		}
		if status.UnitPath != "" {
			fmt.Fprintf(standardOutput, "Unit: %s\n", status.UnitPath)
		}
		writeLingeringSummary(standardOutput, status.Lingering, status.LingeringHint)
		return 0
	}

	fmt.Fprintf(standardOutput, "Service: %s (%s)\n", status.State, status.Mode)
	if status.Manager != "" {
		fmt.Fprintf(standardOutput, "Manager: %s\n", status.Manager)
	}
	if status.UnitPath != "" {
		fmt.Fprintf(standardOutput, "Unit: %s\n", status.UnitPath)
	}
	if status.BinaryPath != "" {
		if status.State == service.StateBinaryMissing {
			fmt.Fprintf(standardOutput, "Binary: %s (missing)\n", status.BinaryPath)
		} else {
			fmt.Fprintf(standardOutput, "Binary: %s\n", status.BinaryPath)
		}
	}
	if status.LogPath != "" {
		fmt.Fprintf(standardOutput, "Log: %s\n", status.LogPath)
	}
	if status.Detail != "" {
		fmt.Fprintf(standardOutput, "Detail: %s\n", status.Detail)
	}
	writeLingeringSummary(standardOutput, status.Lingering, status.LingeringHint)
	return 0
}

func writeLingeringSummary(output io.Writer, lingering *bool, hint string) {
	if lingering == nil && hint == "" {
		return
	}
	switch {
	case lingering != nil && *lingering:
		fmt.Fprintln(output, "Lingering: enabled")
	case lingering != nil && !*lingering:
		fmt.Fprintln(output, "Lingering: disabled")
		if hint != "" {
			fmt.Fprintf(output, "To keep the service running after logout, run: %s\n", hint)
		}
	default:
		fmt.Fprintln(output, "Lingering: unknown")
		if hint != "" {
			fmt.Fprintf(output, "To keep the service running after logout, run: %s\n", hint)
		}
	}
}
