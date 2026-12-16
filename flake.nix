# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
{
  description = "ectobase-provider-evpn development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils, ... }:
    # The agent is Linux only (netlink); the VM tests and the guest are x86_64.
    flake-utils.lib.eachSystem [ "x86_64-linux" ] (system:
      let
        pkgs = import nixpkgs { inherit system; };
        lib = pkgs.lib;
        testGuest = pkgs.callPackage ./nix/test-guest.nix { };
        vmtest = import ./nix/vmtest { inherit pkgs testGuest; };
        k8sSchemas = pkgs.callPackage ./nix/k8s-schemas.nix { };
      in
      {
        # The binaries and their images (nix/packages.nix), tagged with the
        # revision (a dirty tree's ends in -dirty), and the end-to-end
        # test's guest (nix/test-guest.nix).
        packages = import ./nix/packages.nix {
          inherit pkgs;
          rev = self.shortRev or self.dirtyShortRev or "unknown";
        } // { test-guest = testGuest; };

        # The NixOS VM test (nix/vmtest): make test-vm runs its driver
        # outside the sandbox, with the binaries it builds in the dev shell.
        checks.vm-e2e = vmtest.mkTest {
          name = "e2e";
          testScript = builtins.readFile ./nix/vmtest/e2e.py;
        };
        # hack/test-chart.sh, offline (make test-chart runs it in the dev shell).
        checks.chart = pkgs.callPackage ./nix/chart-check.nix {
          inherit k8sSchemas;
          src = lib.cleanSource ./.;
          chart = "deploy/helm/ectobase-provider-evpn";
          namespace = "ectobase-evpn-system";
          golden = "e2e";
          # The defaults render nothing: the reflectors are required.
          skipDefaults = true;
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
            kubernetes-helm
            kubeconform
            kind # make kind-smoke
            kubectl
          ];
          # hack/test-chart.sh validates against these.
          ECTOBASE_K8S_SCHEMAS = k8sSchemas;
        };
      });
}
