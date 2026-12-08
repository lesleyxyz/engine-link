module engine-link/edge

go 1.26.0

require (
	enginedj-eaas v0.0.0-00010101000000-000000000000
	google.golang.org/grpc v1.84.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.61.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
)

// enginedj-eaas lives at github.com/lesleyxyz/enginedj-eaas; its go.mod keeps the module
// path "enginedj-eaas", so it is pulled in through this replace, pinned to a commit.
// To build against a local checkout instead (e.g. while changing it), run from edge/:
//   go mod edit -replace enginedj-eaas=../../rea-enginedj-eaas
replace enginedj-eaas => github.com/lesleyxyz/enginedj-eaas v0.0.0-20261208170436-7b69b1e83ddf
