module kevaso.com/provider-linode

go 1.27

toolchain go1.27.4

require (
	github.com/creack/pty v1.1.24
	github.com/linode/linodego v1.69.1
	github.com/osrg/gobgp/v3 v3.37.0
	go.yaml.in/yaml/v3 v3.0.4
	golang.org/x/crypto v0.58.0
	google.golang.org/protobuf v1.36.12
	kevaso.com/core/api v0.0.0-00010101000000-000000000000
	kevaso.com/core/sdk v0.0.0-20261127092017-e1a1ac5a667b
)

require (
	github.com/dgryski/go-farm v0.0.0-20200201041132-a6ae2369ad13 // indirect
	github.com/eapache/channels v1.1.0 // indirect
	github.com/eapache/queue v1.1.0 // indirect
	github.com/fsnotify/fsnotify v1.9.0 // indirect
	github.com/go-resty/resty/v2 v2.17.2 // indirect
	github.com/go-viper/mapstructure/v2 v2.4.0 // indirect
	github.com/google/go-querystring v1.2.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/k-sone/critbitgo v1.4.0 // indirect
	github.com/pelletier/go-toml/v2 v2.2.4 // indirect
	github.com/sagikazarmark/locafero v0.11.0 // indirect
	github.com/sirupsen/logrus v1.9.3 // indirect
	github.com/sourcegraph/conc v0.3.1-0.20240121214520-5f936abd7ae8 // indirect
	github.com/spf13/afero v1.15.0 // indirect
	github.com/spf13/cast v1.10.0 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/spf13/viper v1.21.0 // indirect
	github.com/subosito/gotenv v1.6.0 // indirect
	github.com/vishvananda/netlink v1.2.1 // indirect
	github.com/vishvananda/netns v0.0.4 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261104224025-d1e00e9f33ab // indirect
	google.golang.org/grpc v1.85.0 // indirect
	gopkg.in/ini.v1 v1.67.2 // indirect
)

// Core's provider SDK isn't pushed yet: these point at a local checkout of it (temporary).
replace kevaso.com/core/sdk => /private/tmp/claude-501/-Users-gluwadl-ai-sandbox-project-kevaso-core--claude-worktrees-release-pipeline-68bab1/1992324a-3b75-42d8-a89f-f620aca000d1/scratchpad/prov/sdk

replace kevaso.com/core/api => /private/tmp/claude-501/-Users-gluwadl-ai-sandbox-project-kevaso-core--claude-worktrees-release-pipeline-68bab1/1992324a-3b75-42d8-a89f-f620aca000d1/scratchpad/prov/api
