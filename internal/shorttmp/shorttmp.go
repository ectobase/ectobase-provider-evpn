// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package shorttmp gives tests short directories under /tmp, for unix
// sockets (their paths are limited to 107 bytes, too few for t.TempDir).
// A test binary that is killed runs no cleanup: the next Dir, in any test
// binary, removes the directories of test processes that are gone.
package shorttmp

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// Prefix starts every directory's name, then the test process's PID.
const Prefix = "evpnt-"

var (
	mu sync.Mutex
	// reaped is set once this process removed the directories of gone
	// processes.
	reaped bool
)

// Dir returns a new directory /tmp/<Prefix><pid>-<name>-<random>,
// removed when the test ends.
func Dir(t testing.TB, name string) string {
	t.Helper()
	mu.Lock()
	if !reaped {
		reap()
		reaped = true
	}
	mu.Unlock()
	dir, err := os.MkdirTemp("/tmp", fmt.Sprintf("%s%d-%s-", Prefix, os.Getpid(), name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// reap removes the directories whose process is gone.
func reap() {
	matches, _ := filepath.Glob(filepath.Join("/tmp", Prefix+"*"))
	for _, m := range matches {
		pid, _, ok := strings.Cut(strings.TrimPrefix(filepath.Base(m), Prefix), "-")
		n, err := strconv.Atoi(pid)
		if !ok || err != nil || n <= 0 || n == os.Getpid() {
			continue
		}
		if err := syscall.Kill(n, 0); errors.Is(err, syscall.ESRCH) {
			_ = os.RemoveAll(m)
		}
	}
}
