package migrationwrite

import (
	"ptah.run/internal/atlasmigrateimport"
)

// ReadsNativeAtlasDir reports whether format selects a native Atlas directory
// rather than an external-tool directory converted in memory. Only a native
// Atlas directory is read as-is, keeping whatever atlas.sum it carries; every
// other format is rebuilt as up-only Atlas migrations with no integrity file.
//
// It does not report whether integrity is enforced. Both kinds of directory
// are gated — the source directory carries atlas.sum in either case — they
// differ only in which files that sum covers (#973).
func ReadsNativeAtlasDir(format atlasmigrateimport.Format) bool {
	return format == atlasmigrateimport.FormatAtlas
}
