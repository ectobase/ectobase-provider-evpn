module github.com/ectobase/ectobase-provider-evpn

go 1.27.4

// The core, its ERI module and the apiserver-kit fork are local checkouts
// until they are published.
replace (
	github.com/ectobase/ectobase => ../ectobase
	github.com/ectobase/ectobase/eri => ../ectobase/eri
	go.opendefense.cloud/kit => ../apiserver-kit
)

require (
	github.com/ectobase/ectobase/eri v0.0.0-00010101000000-000000000000
	github.com/vishvananda/netlink v1.3.1
	google.golang.org/grpc v1.83.2
)

require (
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/zapr v1.3.0 // indirect
	github.com/spf13/afero v1.12.0 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/vishvananda/netns v0.0.5 // indirect
	go.uber.org/multierr v1.10.0 // indirect
	go.uber.org/zap v1.27.0 // indirect
	go.yaml.in/yaml/v2 v2.4.4 // indirect
	golang.org/x/net v0.58.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260803160001-6ac0973c030d // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	sigs.k8s.io/controller-runtime/tools/setup-envtest v0.25.3 // indirect
	sigs.k8s.io/yaml v1.6.0 // indirect
)

tool sigs.k8s.io/controller-runtime/tools/setup-envtest
