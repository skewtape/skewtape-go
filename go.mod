// The module path is the SDK repository, github.com/skewtape/skewtape-go
// (Olivier created it on 14 Nov 2026, private for now); release-sdks.yml
// mirrors this package there and tags it, which is how go get finds it.
module github.com/skewtape/skewtape-go

go 1.24.0

require (
	github.com/coder/websocket v1.8.15
	github.com/oapi-codegen/runtime v1.6.0
)

require (
	github.com/apapsch/go-jsonmerge/v2 v2.0.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
)
