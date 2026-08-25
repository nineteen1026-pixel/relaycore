package relaycore

import "embed"

// WebFS contains the operator console and is linked into the binary.
//
//go:embed web
var WebFS embed.FS

const WebRoot = "web"
