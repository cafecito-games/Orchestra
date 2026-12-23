//go:build windows

package localstate

import (
	"syscall"
	"unsafe"
)

func inspectProcessParent(processID int) (int, string, bool) {
	if processID <= 0 {
		return 0, "", false
	}
	snapshot, err := syscall.CreateToolhelp32Snapshot(syscall.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return 0, "", false
	}
	defer func() {
		_ = syscall.CloseHandle(snapshot)
	}()

	var entry syscall.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := syscall.Process32First(snapshot, &entry); err != nil {
		return 0, "", false
	}
	target := uint32(processID)
	for {
		if entry.ProcessID == target {
			if entry.ParentProcessID == 0 {
				return 0, "", false
			}
			return int(entry.ParentProcessID), syscall.UTF16ToString(entry.ExeFile[:]), true
		}
		if err := syscall.Process32Next(snapshot, &entry); err != nil {
			return 0, "", false
		}
	}
}
