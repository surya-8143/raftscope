// Package scenarios holds the guided demos the gateway plays: each JSON
// file is a list of timed steps, each an action with narration. They are
// embedded in the binary; `raftscope cluster --scenarios DIR` reads them
// from disk instead, for editing. docs/API.md describes the format.
package scenarios

import "embed"

// FS holds every scenario file.
//
//go:embed *.json
var FS embed.FS
