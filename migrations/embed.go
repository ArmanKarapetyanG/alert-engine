// Package migrations embeds the forward-only schema that alertd applies at start-up.
package migrations

import "embed"

// Files holds the migrations, applied in file-name order.
//
//go:embed *.sql
var Files embed.FS
