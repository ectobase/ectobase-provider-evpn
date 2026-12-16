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
in
lib.genAttrs binaries bin // {
  ectobase-provider-evpn = evpn;
  image-ectobase-evpn-controller = image { name = "ectobase-evpn-controller"; user = "65532:65532"; };
  # Root for the BGP port (179).
  image-ectobase-evpn-rr = image { name = "ectobase-evpn-rr"; user = "0:0"; };
  # Root: taps, bridges, VXLAN, DHCP's packet sockets; kmod for the init
  # container's modprobe, iproute2 for diagnostics.
  image-ectobase-evpn-node = image { name = "ectobase-evpn-node"; user = "0:0"; contents = [ pkgs.kmod pkgs.iproute2 ]; };
}
