// Package cirqleupgrades holds the schema of CIRQLE's own tables. It has its
// own version table so its numbers never collide with upstream's whatsapp_version.
package cirqleupgrades

import (
	"embed"

	"go.mau.fi/util/dbutil"
)

//go:embed *.sql
var rawUpgrades embed.FS

var Table = dbutil.BuildUpgradeTable().
	WithFS(rawUpgrades).
	Finish()
