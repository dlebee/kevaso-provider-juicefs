module kevaso.com/provider-juicefs

go 1.27

toolchain go1.27.4

require (
	kevaso.com/core/sdk v0.0.0-20261113214534-56bce1f117ee
	kevaso.com/provider-linode v0.0.0-20261116051946-5845e14c1170
)

require (
	github.com/go-resty/resty/v2 v2.17.2 // indirect
	github.com/google/go-querystring v1.2.0 // indirect
	github.com/linode/linodego v1.69.1 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261104224025-d1e00e9f33ab // indirect
	google.golang.org/grpc v1.85.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/ini.v1 v1.67.2 // indirect
)

// Temporary: core's provider SDK isn't pushed yet. Swap these for a pushed version.
replace kevaso.com/core/sdk => /private/tmp/claude-501/-Users-gluwadl-ai-sandbox-project-kevaso-core--claude-worktrees-release-pipeline-68bab1/1992324a-3b75-42d8-a89f-f620aca000d1/scratchpad/prov/sdk

replace kevaso.com/core/api => /private/tmp/claude-501/-Users-gluwadl-ai-sandbox-project-kevaso-core--claude-worktrees-release-pipeline-68bab1/1992324a-3b75-42d8-a89f-f620aca000d1/scratchpad/prov/api
