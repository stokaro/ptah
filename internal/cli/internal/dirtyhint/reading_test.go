package dirtyhint_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/dirtyhint"
	"ptah.run/internal/repaircommand"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// TestReadingSelection names the flags that make a printed command read the
// directory and the revision table the command that printed it read: the
// Atlas revision format, and the schema and the table the command was given.
// A table that the command names in a schema the default placement would not
// choose is otherwise read where that placement puts it.
func TestReadingSelection(t *testing.T) {
	atlasDir := fstest.MapFS{"1_a.sql": &fstest.MapFile{Data: []byte("SELECT 1;\n")}}
	tests := []struct {
		name    string
		reading dirtyhint.Reading
		want    repaircommand.Selection
	}{
		{
			name:    "defaults",
			reading: dirtyhint.Reading{Dir: atlasDir, DirFormat: migrationfile.DirFormatAuto},
		},
		{
			name: "an atlas table",
			reading: dirtyhint.Reading{
				Dir: atlasDir, DirFormat: migrationfile.DirFormatAtlas, RevisionFormat: migrator.RevisionTableFormatAtlas,
			},
			want: repaircommand.AtlasTable,
		},
		{
			name: "an atlas table in a named schema",
			reading: dirtyhint.Reading{
				Dir: atlasDir, DirFormat: migrationfile.DirFormatAtlas, RevisionFormat: migrator.RevisionTableFormatAtlas,
				Schema: "custom",
			},
			want: repaircommand.AtlasTable + " --migrations-schema custom",
		},
		{
			name: "a named schema and table",
			reading: dirtyhint.Reading{
				Dir: atlasDir, DirFormat: migrationfile.DirFormatAuto, Schema: "audit", Table: "revisions",
			},
			want: " --migrations-schema audit --migrations-table revisions",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got := tt.reading.Selection()

			c.Assert(got, qt.Equals, tt.want)
		})
	}
}
