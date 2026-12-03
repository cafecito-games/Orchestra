//go:build windows

package localstate

import "syscall"

const processStillActive uint32 = 259

// IsProcessAlive reports whether a process with the given identifier currently exists.
func IsProcessAlive(processID int) bool {
	if processID <= 0 {
		return false
	}
	handle, err := syscall.OpenProcess(syscall.PROCESS_QUERY_INFORMATION, false, uint32(processID))
	if err != nil {
		return false
	}
	defer func() {
		_ = syscall.CloseHandle(handle)
	}()
	var exitCode uint32
	if getErr := syscall.GetExitCodeProcess(handle, &exitCode); getErr != nil {
		return false
	}
	return exitCode == processStillActive
}
