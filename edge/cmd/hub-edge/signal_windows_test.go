package main

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup lets a test send the child Ctrl-Break, as the core does
// on Windows (Popen with CREATE_NEW_PROCESS_GROUP, then
// send_signal(CTRL_BREAK_EVENT)).
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

func interrupt(cmd *exec.Cmd) error {
	proc := syscall.NewLazyDLL("kernel32.dll").NewProc("GenerateConsoleCtrlEvent")
	if r, _, err := proc.Call(syscall.CTRL_BREAK_EVENT, uintptr(cmd.Process.Pid)); r == 0 {
		return err
	}
	return nil
}
