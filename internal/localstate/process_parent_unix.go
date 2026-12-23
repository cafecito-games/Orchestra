//go:build !windows

package localstate

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const processInspectTimeout = 250 * time.Millisecond

func inspectProcessParent(processID int) (int, string, bool) {
	if processID <= 0 {
		return 0, "", false
	}
	if runtime.GOOS == "linux" {
		if parentPID, commandName, ok := inspectLinuxProcStat(processID); ok {
			return parentPID, commandName, true
		}
	}
	inspectContext, cancel := context.WithTimeout(context.Background(), processInspectTimeout)
	defer cancel()
	output, err := exec.CommandContext(inspectContext, "ps", "-o", "ppid=,comm=", "-p", strconv.Itoa(processID)).Output()
	if err != nil {
		return 0, "", false
	}
	return parseUnixPSParentOutput(string(output))
}

func inspectLinuxProcStat(processID int) (int, string, bool) {
	rawBytes, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(processID), "stat"))
	if err != nil {
		return 0, "", false
	}
	return parseLinuxProcStat(string(rawBytes))
}

func parseLinuxProcStat(raw string) (int, string, bool) {
	openParen := strings.IndexByte(raw, '(')
	closeParen := strings.LastIndexByte(raw, ')')
	if openParen < 0 || closeParen <= openParen || closeParen+2 >= len(raw) {
		return 0, "", false
	}
	commandName := raw[openParen+1 : closeParen]
	fields := strings.Fields(raw[closeParen+1:])
	if len(fields) < 2 {
		return 0, "", false
	}
	parentPID, err := strconv.Atoi(fields[1])
	if err != nil || parentPID <= 0 {
		return 0, "", false
	}
	return parentPID, commandName, true
}

func parseUnixPSParentOutput(raw string) (int, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, "", false
	}
	firstSpace := strings.IndexAny(trimmed, " \t")
	if firstSpace <= 0 {
		return 0, "", false
	}
	parentPID, err := strconv.Atoi(trimmed[:firstSpace])
	if err != nil || parentPID <= 0 {
		return 0, "", false
	}
	commandName := strings.TrimSpace(trimmed[firstSpace+1:])
	if commandName == "" {
		return 0, "", false
	}
	return parentPID, commandName, true
}
