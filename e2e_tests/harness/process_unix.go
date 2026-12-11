//go:build unix

package harness

import (
	"os/exec"
	"syscall"
)

// killProcessGroup starts cmd in a new process group and makes a cancel kill
// the whole group. uv and node can start child processes.
func killProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
}
