//go:build !windows

package cli

import (
	"os/exec"
	"syscall"
)

// detach makes cmd outlive its parent and its terminal.
func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }
