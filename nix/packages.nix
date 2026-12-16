# The binaries and their images (dockerTools). rev tags the images.
{ pkgs, rev }:
let
  lib = pkgs.lib;
  binaries = [ "ectobase-evpn-controller" "ectobase-evpn-node" "ectobase-evpn-rr" ];
  evpn = pkgs.buildGoModule {
    pname = "ectobase-provider-evpn";
    version = rev;
    src = lib.cleanSource ../.;
    vendorHash = lib.fileContents ./vendor-hash;
    # One name at every revision: the modules are fetched again only when
    # go.mod or go.sum change.
    overrideModAttrs = _: { name = "ectobase-provider-evpn-go-modules"; };
    subPackages = map (b: "cmd/${b}") binaries;
    env.CGO_ENABLED = "0";
    ldflags = [ "-s" "-w" ];
    # make test runs the tests (envtest, user namespaces).
    doCheck = false;
  };
  # One binary per package, so that an image holds only its own.
  bin = name: pkgs.runCommand name { meta.mainProgram = name; } ''
    install -Dm755 ${evpn}/bin/${name} $out/bin/${name}
  '';
  image = { name, user, contents ? [ ] }: pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/${name}";
    tag = rev;
    inherit contents;
    config = {
      Entrypoint = [ "${bin name}/bin/${name}" ];
      User = user;
      Env = [ "PATH=/bin" ];
    };
  };
  # The node image's init container: loads the kernel modules not loaded
  # yet. A module is loaded when /sys/module/<name> exists (a dash in the
  # name is an underscore); modprobe is not asked about it, since it fails,
  # loaded or not, where it cannot find the module files (NixOS keeps them
  # outside /lib/modules).
  loadModules = pkgs.writeShellApplication {
    name = "ectobase-evpn-load-modules";
    runtimeInputs = [ pkgs.kmod ];
    text = ''
      missing=()
      for m in "$@"; do
        if [ ! -d "/sys/module/''${m//-/_}" ]; then missing+=("$m"); fi
      done
      if [ "''${#missing[@]}" -eq 0 ]; then exit 0; fi
      echo "ectobase-evpn-load-modules: loading ''${missing[*]}" >&2
      exec modprobe -a "''${missing[@]}"
    '';
  };
in
lib.genAttrs binaries bin // {
  ectobase-provider-evpn = evpn;
  image-ectobase-evpn-controller = image { name = "ectobase-evpn-controller"; user = "65532:65532"; };
  # Root for the BGP port (179).
  image-ectobase-evpn-rr = image { name = "ectobase-evpn-rr"; user = "0:0"; };
  # Root: taps, bridges, VXLAN, DHCP's packet sockets; the init
  # container's ectobase-evpn-load-modules and kmod, iproute2 for
  # diagnostics.
  image-ectobase-evpn-node = image { name = "ectobase-evpn-node"; user = "0:0"; contents = [ loadModules pkgs.kmod pkgs.iproute2 ]; };
}
