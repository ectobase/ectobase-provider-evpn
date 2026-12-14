// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package shorttmp

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestDirIsShortAndGoesWithTheTest: the directory is under /tmp, short
// enough for a unix socket, and removed when the test ends.
func TestDirIsShortAndGoesWithTheTest(t *testing.T) {
	var dir string
	t.Run("user", func(t *testing.T) {
		dir = Dir(t, "x")
		if !strings.HasPrefix(dir, "/tmp/") || len(filepath.Join(dir, "run", "node.sock")) > 60 {
			t.Fatalf("dir %s: want a short one under /tmp", dir)
		}
		if err := os.WriteFile(filepath.Join(dir, "f"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("%s is left after the test: %v", dir, err)
	}
}

// TestDirReapsAKilledRunsDirectories: a directory a test binary left when
// it was killed (no cleanup ran) is removed by the next Dir; one of a
// process that still runs stays.
func TestDirReapsAKilledRunsDirectories(t *testing.T) {
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	dead := cmd.Process.Pid
	left := filepath.Join("/tmp", fmt.Sprintf("%s%d-x-%s", Prefix, dead, "left"))
	if err := os.MkdirAll(filepath.Join(left, "run"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(left) })
	live := filepath.Join("/tmp", fmt.Sprintf("%s%d-x-%s", Prefix, os.Getppid(), "live"))
	if err := os.MkdirAll(live, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(live) })
	reaped = false
	Dir(t, "x")
	if _, err := os.Stat(left); !os.IsNotExist(err) {
		t.Fatalf("the killed run's %s stays: %v", left, err)
	}
	if _, err := os.Stat(live); err != nil {
		t.Fatalf("a running process's %s was removed: %v", live, err)
	}
}
