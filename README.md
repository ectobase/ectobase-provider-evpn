<p align="center"><img src="docs/assets/logo.svg" alt="ectobase" width="240"></p>

# ectobase-provider-evpn

Private networks for the VMs of [ectobase](https://github.com/ectobase/ectobase) across all hosts, with BGP EVPN and
VXLAN. A VM keeps its address when it moves, and a lost host is cut off without its help.

**This is a demonstration, not a production dataplane.** It is right and small, and its
[limits](https://evpn.ectobase.dev/how-it-works/limits/) are written down. Take it to try ectobase, and to learn how a
network provider works.

**Documentation: [evpn.ectobase.dev](https://evpn.ectobase.dev)**

| You want to | Read |
|---|---|
| know whether it fits | [What it does](https://evpn.ectobase.dev/#what-it-does) |
| install it | [Install](https://evpn.ectobase.dev/install/) |
| connect VMs | [Use](https://evpn.ectobase.dev/use/) |
| understand it | [How it works](https://evpn.ectobase.dev/how-it-works/) |
| find out why something waits | [When something is wrong](https://evpn.ectobase.dev/operate/troubleshoot/) |
| change it | [Contribute](https://evpn.ectobase.dev/contribute/) |

ectobase is a prototype too. Nobody runs either in production yet.

## Build it

[Nix](https://nixos.org/download/) brings every tool:

```sh
nix develop
make build lint test
nix run .#docs-serve   # the documentation, while you edit it
```

## License

[Apache-2.0](LICENSE)
