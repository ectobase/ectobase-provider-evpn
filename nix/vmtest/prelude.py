# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The harness's helpers (nix/vmtest/prelude.py), prepended to every script.
import shlex


def put(m, path, content, mode="0644"):
    """Write content to path on machine m."""
    m.succeed(f"mkdir -p $(dirname {path}) && printf %s {shlex.quote(content)} > {path} && chmod {mode} {path}")


def eth1(m):
    """m's address on the test VLAN."""
    return m.succeed("ip -4 -o addr show eth1 | awk '{print $4}' | cut -d/ -f1").strip()
