//go:build !unix

package harness

import "os/exec"

// killProcessGroup keeps the default cancel of cmd, which kills only the
// process. A child process of uv or node can outlive it.
func killProcessGroup(*exec.Cmd) {}
