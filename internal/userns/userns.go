// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package userns runs a package's tests in a new user and network
// namespace in which the test process is root, so they can create
// bridges, VXLAN devices, taps and raw sockets without root on the host:
// Main re-executes the test binary under unshare(1). As root, or already
// re-executed, it runs the tests directly. Where `unshare -rn true` fails,
// it fails under EnvRequire; otherwise Require skips each test that needs
// the namespace, saying why.
package userns

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/vishvananda/netlink"
)

const (
	envIn = "ECTOBASE_EVPN_IN_USERNS"
	// EnvRequire, set to 1, makes a missing namespace fail the tests
	// instead of skipping them.
	EnvRequire = "ECTOBASE_EVPN_REQUIRE_NETNS"
)

// missing is why Main could not enter a namespace; "" when it did.
var missing string

// Main runs the tests of a package in the namespace: call it from TestMain,
// os.Exit(userns.Main(m)).
func Main(m *testing.M) int {
	if os.Getenv(envIn) == "1" {
		lo, err := netlink.LinkByName("lo")
		if err == nil {
			err = netlink.LinkSetUp(lo)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "userns: bringing up lo:", err)
			return 1
		}
		return m.Run()
	}
	if os.Geteuid() == 0 {
		return m.Run()
	}
	path, err := exec.LookPath("unshare")
	if err == nil {
		var out []byte
		if out, err = exec.Command(path, "-rn", "true").CombinedOutput(); err != nil {
			err = fmt.Errorf("unshare -rn true: %w: %s", err, strings.TrimSpace(string(out)))
		}
	}
	if err != nil {
		if os.Getenv(EnvRequire) == "1" {
			fmt.Fprintln(os.Stderr, "userns: no user and network namespace:", err)
			return 1
		}
		missing = err.Error()
		return m.Run()
	}
	cmd := exec.Command(path, append([]string{"--user", "--map-root-user", "--net", "--", os.Args[0]}, os.Args[1:]...)...)
	cmd.Env = append(os.Environ(), envIn+"=1")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		fmt.Fprintln(os.Stderr, "userns:", err)
		return 1
	}
	return 0
}

// Require skips the test unless it runs as root in its own namespace.
func Require(t testing.TB) {
	t.Helper()
	if missing != "" {
		t.Skipf("no user and network namespace: %s", missing)
	}
	if os.Getenv(envIn) != "1" && os.Geteuid() != 0 {
		t.Skip("not in a user and network namespace: run the package's tests through userns.Main")
	}
}
