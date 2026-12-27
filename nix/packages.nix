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
  image = { name, user, contents ? [ ], extraCommands ? "", path ? "/bin" }: pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/${name}";
    tag = rev;
    inherit contents extraCommands;
    config = {
      Entrypoint = [ "${bin name}/bin/${name}" ];
      User = user;
      # The registry shows them, and links the image to its repository.
      Labels = {
        "org.opencontainers.image.source" = "https://github.com/ectobase/ectobase-provider-evpn";
        "org.opencontainers.image.revision" = rev;
      };
      Env = [ "PATH=${path}" ];
    };
  };
  # The node image's init container: loads the kernel modules not loaded
  # yet. A module is loaded when /sys/module/<name> exists (a dash in the
  # name is an underscore); modprobe is not asked about it, since it fails,
  # loaded or not, where it cannot find the module files (NixOS keeps them
  # outside /lib/modules).
  #
  # It runs from /opt/ectobase/bin, outside /nix/store: on NixOS hosts the
  # chart mounts the host's /nix/store over the image's (node.mountNixStore,
  # for the module tree's links into it), which hides every store path of
  # the image there. So a busybox sh script, with a static busybox as sh and
  # a static kmod (XZ and ZSTD modules) as modprobe and modinfo.
  loadModules = pkgs.writeTextFile {
    name = "ectobase-evpn-load-modules";
    executable = true;
    checkPhase = "${pkgs.pkgsStatic.busybox}/bin/busybox sh -n $target";
    text = ''
      #!/opt/ectobase/bin/sh
      set -eu
      missing=
      for m in "$@"; do
        if [ ! -d "/sys/module/''${m//-/_}" ]; then missing="$missing $m"; fi
      done
      [ -n "$missing" ] || exit 0
      echo "ectobase-evpn-load-modules: loading$missing" >&2
      # Unquoted: one argument per module.
      exec /opt/ectobase/bin/modprobe -a $missing
    '';
  };
  optBin = ''
    mkdir -p opt/ectobase/bin
    cp ${pkgs.pkgsStatic.busybox}/bin/busybox opt/ectobase/bin/sh
    cp ${pkgs.pkgsStatic.kmod}/bin/kmod opt/ectobase/bin/kmod
    ln -s kmod opt/ectobase/bin/modprobe
    ln -s kmod opt/ectobase/bin/modinfo
    cp ${loadModules} opt/ectobase/bin/ectobase-evpn-load-modules
  '';
in
lib.genAttrs binaries bin // {
  ectobase-provider-evpn = evpn;
  image-ectobase-evpn-controller = image { name = "ectobase-evpn-controller"; user = "65532:65532"; };
  # Root for the BGP port (179).
  image-ectobase-evpn-rr = image { name = "ectobase-evpn-rr"; user = "0:0"; };
  # Root: taps, bridges, VXLAN, DHCP's packet sockets, and the init
  # container's modprobe. /opt/ectobase/bin holds the init container's
  # tools (also on PATH); iproute2 is for diagnostics.
  image-ectobase-evpn-node = image {
    name = "ectobase-evpn-node";
    user = "0:0";
    contents = [ pkgs.iproute2 ];
    extraCommands = optBin;
    path = "/opt/ectobase/bin:/bin";
  };
}
