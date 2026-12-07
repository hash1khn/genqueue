// Package migrations embeds the SQL migrations so cmd/migrate (and later the
// hosted deploy) carries them inside the binary.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
