# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
{
  description = "ectobase-provider-evpn development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { nixpkgs, flake-utils, ... }:
    # The agent is Linux only (netlink); the VM tests and the guest are x86_64.
    flake-utils.lib.eachSystem [ "x86_64-linux" ] (system:
      let
        pkgs = import nixpkgs { inherit system; };
        testGuest = pkgs.callPackage ./nix/test-guest.nix { };
        vmtest = import ./nix/vmtest { inherit pkgs testGuest; };
      in
      {
        # The end-to-end test's guest (nix/test-guest.nix).
        packages.test-guest = testGuest;

        # The NixOS VM test (nix/vmtest): make test-vm runs its driver
        # outside the sandbox, with the binaries it builds in the dev shell.
        checks.vm-e2e = vmtest.mkTest {
          name = "e2e";
          testScript = builtins.readFile ./nix/vmtest/e2e.py;
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            util-linux # unshare, nsenter: the tests' namespaces
            iproute2 # ip, bridge: the data-path test's guests
            iputils # ping: the data-path test
          ];
        };
      });
}
