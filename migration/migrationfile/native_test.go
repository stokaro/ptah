package migrationfile_test

import (
	"regexp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrationfile"
)

func mapFile(data string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(data)} }

// TestParseNativeFileName_HappyPath reads a native file name as a Ptah file of
// its format: the direction is the last ".up." or ".down." of the name, and a
// checkpoint marker before it marks a checkpoint.
func TestParseNativeFileName_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		file string
		want migrationfile.File
	}{
		{name: "up", file: "0000000001_create_users.up.docfix.json", want: migrationfile.File{Version: 1, Name: "Create Users", Direction: "up",
			Extension: ".docfix.json", MigrationFormat: "docfix.json", Format: migrationfile.DirFormatPtah}},
		{name: "down of a one-segment format", file: "0000000002_drop.down.bson", want: migrationfile.File{Version: 2, Name: "Drop", Direction: "down",
			Extension: ".bson", MigrationFormat: "bson", Format: migrationfile.DirFormatPtah}},
		{name: "checkpoint", file: "0000000003_base.checkpoint.up.docfix.json", want: migrationfile.File{Version: 3, Name: "Base", Direction: "up",
			Extension: ".docfix.json", MigrationFormat: "docfix.json", Format: migrationfile.DirFormatPtah, IsCheckpoint: true}},
		{name: "a description holding a direction", file: "0000000004_set.up.flag.down.docfix.json", want: migrationfile.File{Version: 4, Name: "Set.up.flag",
			Direction: "down", Extension: ".docfix.json", MigrationFormat: "docfix.json", Format: migrationfile.DirFormatPtah}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := migrationfile.ParseNativeFileName(test.file)

			c.Assert(err, qt.IsNil)
			c.Assert(*got, qt.Equals, test.want)
		})
	}
}

// TestParseNativeFileName_FailurePath refuses a name without the migration
// shape, a SQL file, and a test document kept beside migrations.
func TestParseNativeFileName_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		wantErr string
	}{
		{name: "a SQL file", file: "0000000001_a.up.sql", wantErr: "invalid native migration file name format"},
		{name: "a SQL file in capitals", file: "0000000001_a.up.SQL", wantErr: "invalid native migration file name format"},
		{name: "a YAML test", file: "0000000001_a.up.yaml", wantErr: "invalid native migration file name format"},
		{name: "a YML test", file: "0000000001_a.up.case.YML", wantErr: "invalid native migration file name format"},
		{name: "an HCL test", file: "0000000001_a.up.test.hcl", wantErr: "invalid native migration file name format"},
		{name: "a short version", file: "1_a.up.docfix.json", wantErr: "invalid native migration file name format"},
		{name: "no direction", file: "0000000001_a.docfix.json", wantErr: "invalid native migration file name format"},
		{name: "no extension", file: "0000000001_a.up.", wantErr: "invalid native migration file name format"},
		{name: "an empty description", file: "0000000001_.up.docfix.json", wantErr: "migration name cannot be empty"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := migrationfile.ParseNativeFileName(test.file)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestNativeFileName_ReadsBack writes a name ParseNativeFileName reads back.
func TestNativeFileName_ReadsBack(t *testing.T) {
	c := qt.New(t)

	name := migrationfile.NativeFileName(42, "Create Users", "down", "docfix.json")
	got, err := migrationfile.ParseNativeFileName(name)

	c.Assert(name, qt.Equals, "0000000042_create_users.down.docfix.json")
	c.Assert(err, qt.IsNil)
	c.Assert(got.Version, qt.Equals, int64(42))
	c.Assert(got.Direction, qt.Equals, "down")
	c.Assert(got.MigrationFormat, qt.Equals, "docfix.json")
}

// TestReadingDiscover_HappyPath reads the files of a format the reading
// accepts as Ptah files, at any depth, and leaves every other file alone: a
// README, a YAML test shaped like a migration, and a file that has no
// migration shape.
func TestReadingDiscover_HappyPath(t *testing.T) {
	fsys := fstest.MapFS{
		"0000000001_init.up.docfix.json":        mapFile(`{"op":"create"}`),
		"0000000001_init.down.docfix.json":      mapFile(`{"op":"drop"}`),
		"nested/0000000002_more.up.docfix.json": mapFile(`{}`),
		"README.md":                             mapFile("notes"),
		"0000000003_case.up.yaml":               mapFile("name: case"),
		"docfix.json":                           mapFile("{}"),
	}
	tests := []struct {
		name    string
		reading migrationfile.Reading
	}{
		{name: "declared", reading: migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}},
		{name: "declared in the Ptah format", reading: migrationfile.Reading{Format: migrationfile.DirFormatPtah, MigrationFormats: []string{"other", "docfix.json"}}},
		{name: "any format", reading: migrationfile.Reading{AnyMigrationFormat: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := test.reading.Discover(fsys)

			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 3)
			c.Assert(files[0].Path, qt.Equals, "0000000001_init.down.docfix.json")
			c.Assert(files[0].MigrationFormat, qt.Equals, "docfix.json")
			c.Assert(files[0].OrderKey, qt.Equals, int64(1))
			c.Assert(files[1].Path, qt.Equals, "0000000001_init.up.docfix.json")
			c.Assert(files[2].Path, qt.Equals, "nested/0000000002_more.up.docfix.json")
			c.Assert(files[2].Format, qt.Equals, migrationfile.DirFormatPtah)
		})
	}
}

// TestReadingDiscover_LeavesOutLeftoverCopies reads a SQL directory, and a
// directory of a declared format, as if their leftover copies were absent: an
// editor's backup ending in "~" and a merge tool's or a person's copy whose
// extension extends sql, the declared format or the format of another file of
// the directory, at any depth. An extension the reading declares exactly is a
// migration of that format, whatever it extends.
func TestReadingDiscover_LeavesOutLeftoverCopies(t *testing.T) {
	tests := []struct {
		name     string
		reading  migrationfile.Reading
		fsys     fstest.MapFS
		wantPath []string
	}{
		{name: "SQL", reading: migrationfile.Reading{}, fsys: fstest.MapFS{
			"0000000001_init.up.sql":          mapFile("SELECT 1;"),
			"0000000001_init.down.sql":        mapFile("SELECT 1;"),
			"0000000001_init.up.sql.orig":     mapFile("SELECT 2;"),
			"0000000001_init.up.SQL.bak":      mapFile("SELECT 2;"),
			"0000000001_init.down.sql~":       mapFile("SELECT 2;"),
			"nested/0000000002_a.up.sql.orig": mapFile("SELECT 2;"),
			"0000000001_init.UP.sql.orig":     mapFile("SELECT 2;"),
			"0000000001_init.up.docfix.json~": mapFile("{}"),
		}, wantPath: []string{"0000000001_init.down.sql", "0000000001_init.up.sql"}},
		{name: "a declared format", reading: migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}, fsys: fstest.MapFS{
			"0000000001_init.up.docfix.json":      mapFile("{}"),
			"0000000001_init.down.docfix.json":    mapFile("{}"),
			"0000000001_init.up.docfix.json.orig": mapFile("{}"),
			"0000000001_init.up.DOCFIX.JSON.rej":  mapFile("{}"),
		}, wantPath: []string{"0000000001_init.down.docfix.json", "0000000001_init.up.docfix.json"}},
		{name: "a format of another file, any format", reading: migrationfile.Reading{AnyMigrationFormat: true}, fsys: fstest.MapFS{
			"0000000001_init.up.docfix.json":       mapFile("{}"),
			"0000000001_init.down.docfix.json":     mapFile("{}"),
			"0000000001_init.up.docfix.json.orig":  mapFile("{}"),
			"0000000001_init.up.DOCFIX.JSON.rej":   mapFile("{}"),
			"0000000002_more.down.docfix.json.bak": mapFile("{}"),
			"nested/0000000003_b.up.docfix.json":   mapFile("{}"),
			"0000000003_b.up.docfix.json.orig":     mapFile("{}"),
		}, wantPath: []string{"0000000001_init.down.docfix.json", "0000000001_init.up.docfix.json", "nested/0000000003_b.up.docfix.json"}},
		{name: "an extension declared exactly", reading: migrationfile.Reading{MigrationFormats: []string{"sql.json", "docfix.json.gz"}}, fsys: fstest.MapFS{
			"0000000001_init.up.sql.json":       mapFile("{}"),
			"0000000001_init.down.sql.json":     mapFile("{}"),
			"0000000002_more.up.docfix.json.gz": mapFile("{}"),
		}, wantPath: []string{"0000000001_init.down.sql.json", "0000000001_init.up.sql.json", "0000000002_more.up.docfix.json.gz"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := test.reading.Discover(test.fsys)

			c.Assert(err, qt.IsNil)
			paths := make([]string, 0, len(files))
			for _, file := range files {
				paths = append(paths, file.Path)
			}
			c.Assert(paths, qt.DeepEquals, test.wantPath)
		})
	}
}

// TestReadingDiscover_FailurePath_RefusesANearMiss refuses, by name, a
// top-level file whose name comes close to a migration file's and that no
// grammar reads, as a SQL file of such a name is refused: a direction in
// upper case, no direction before a declared format, nine digits, an empty
// name, and a checkpoint with an empty name, alone in the directory.
func TestReadingDiscover_FailurePath_RefusesANearMiss(t *testing.T) {
	declared := migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}
	tests := []struct {
		name       string
		reading    migrationfile.Reading
		file       string
		wantFormat string
	}{
		{name: "up without extension", reading: declared, file: "0000000002_b.up", wantFormat: `the format "docfix\.json"`},
		{name: "down without extension", reading: declared, file: "0000000002_b.DoWN", wantFormat: `the format "docfix\.json"`},
		{name: "a direction in upper case", reading: declared, file: "0000000002_b.UP.docfix.json", wantFormat: `the format "docfix\.json"`},
		{name: "no direction", reading: declared, file: "0000000002_b.docfix.json", wantFormat: `the format "docfix\.json"`},
		{name: "no direction, in upper case", reading: declared, file: "0000000002_b.DOCFIX.JSON", wantFormat: `the format "docfix\.json"`},
		{name: "nine digits", reading: declared, file: "000000002_b.up.docfix.json", wantFormat: `the format "docfix\.json"`},
		{name: "an empty name", reading: declared, file: "0000000002_.up.docfix.json", wantFormat: `the format "docfix\.json"`},
		{name: "a checkpoint with an empty name", reading: declared, file: "0000000001_.checkpoint.up.docfix.json", wantFormat: `the format "docfix\.json"`},
		{name: "two formats declared", reading: migrationfile.Reading{MigrationFormats: []string{"docfix.json", "docfix.bson"}},
			file: "0000000002_b.Up.docfix.bson", wantFormat: `one of the formats "docfix\.json", "docfix\.bson"`},
		{name: "a direction in upper case, any format", reading: migrationfile.Reading{AnyMigrationFormat: true},
			file: "0000000002_b.Down.docfix.json", wantFormat: "a format the engine declares"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := test.reading.Discover(fstest.MapFS{test.file: mapFile("{}")})

			var unread *migrationfile.UnreadFilesError
			c.Assert(err, qt.ErrorAs, &unread)
			c.Assert(unread.Files, qt.DeepEquals, []string{test.file})
			c.Assert(err, qt.ErrorMatches, `migration file no migration grammar reads: `+regexp.QuoteMeta(test.file)+`\. `+
				`Ptah reads a migration directory whole, so it refuses the directory rather than leave this file unapplied; `+
				`name it NNNNNNNNNN_<name>\.up\.<format> or NNNNNNNNNN_<name>\.down\.<format>, with a ten-digit version, a name, `+
				`\.up and \.down in lower case, and `+test.wantFormat+`, or move it out of the directory`)
			c.Assert(files, qt.IsNil)
		})
	}
}

// TestReadingDiscover_FailurePath_RefusesANearMissOfASQLEngine refuses a near
// miss in the reading of an engine that declares no format, and names a SQL
// file in the remedy, since that engine reads SQL migrations only.
func TestReadingDiscover_FailurePath_RefusesANearMissOfASQLEngine(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{"0000000001_init.up.sql": mapFile("SELECT 1;"), "1_seed.up.csv": mapFile("id\n")}

	files, err := migrationfile.Reading{Format: migrationfile.DirFormatPtah}.Discover(fsys)

	c.Assert(err, qt.ErrorMatches, `migration file no migration grammar reads: 1_seed\.up\.csv\. Ptah reads a migration directory `+
		`whole, so it refuses the directory rather than leave this file unapplied; the engine reads SQL migrations only, so `+
		`name it NNNNNNNNNN_<name>\.up\.sql or NNNNNNNNNN_<name>\.down\.sql, with a ten-digit version, a name, and \.up and `+
		`\.down in lower case, or move it out of the directory`)
	c.Assert(files, qt.IsNil)
}

// TestReadingDiscover_FailurePath_RefusesANearMissBesideItsFormat refuses a
// near miss with no direction before the format of another file of the
// directory in a reading that knows no engine, as the run of the engine that
// declares the format refuses it.
func TestReadingDiscover_FailurePath_RefusesANearMissBesideItsFormat(t *testing.T) {
	tests := []struct {
		name    string
		reading migrationfile.Reading
	}{
		{name: "any format", reading: migrationfile.Reading{AnyMigrationFormat: true}},
		{name: "the declared format", reading: migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{
				"0000000001_init.up.docfix.json": mapFile("{}"),
				"0000000002_b.docfix.json":       mapFile("{}"),
			}

			files, err := test.reading.Discover(fsys)

			var unread *migrationfile.UnreadFilesError
			c.Assert(err, qt.ErrorAs, &unread)
			c.Assert(unread.Files, qt.DeepEquals, []string{"0000000002_b.docfix.json"})
			c.Assert(files, qt.IsNil)
		})
	}
}

// TestReadingDiscover_ReadsALoneFileOfAnyFormat reads a file with no direction
// before a format no other file carries as no migration in a reading that
// knows no engine, which cannot tell its format from any other extension.
func TestReadingDiscover_ReadsALoneFileOfAnyFormat(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{"0000000001_init.up.sql": mapFile("SELECT 1;"), "0000000002_b.docfix.json": mapFile("{}")}

	files, err := migrationfile.Reading{AnyMigrationFormat: true}.Discover(fsys)

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
}

// TestReadingDiscover_FailurePath_RefusesFormatsThatExtendOneAnother refuses a
// reading that declares a format extending another one it declares, whatever
// the directory holds: a reader that knows no engine would take a file of the
// longer format beside one of the shorter for a leftover copy.
func TestReadingDiscover_FailurePath_RefusesFormatsThatExtendOneAnother(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{"0000000001_init.up.sql": mapFile("SELECT 1;")}

	files, err := migrationfile.Reading{MigrationFormats: []string{"json.gz", "json"}}.Discover(fsys)

	c.Assert(err, qt.ErrorMatches, `the selected engine declares the migration formats "json" and "json\.gz", and a reader that `+
		`knows no engine, such as ptah\.sum, cannot tell a file of "json\.gz" from a leftover copy of a file of "json", so `+
		`Ptah reads no migration directory for this engine`)
	c.Assert(files, qt.IsNil)
}

// TestReadingDiscover_LeavesANestedNearMissAlone reads a directory whose near
// miss sits below its top level, as a SQL file of such a name there is left
// to the directory it belongs to.
func TestReadingDiscover_LeavesANestedNearMissAlone(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"0000000001_init.up.docfix.json":        mapFile("{}"),
		"0000000001_init.down.docfix.json":      mapFile("{}"),
		"templates/0000000002_b.UP.docfix.json": mapFile("{}"),
		"templates/0000000002_b.UP.sql":         mapFile("SELECT 1;"),
	}

	files, err := migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}.Discover(fsys)

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 2)
}

// TestReadingDiscover_ReadsSQLBesideNative keeps SQL migrations of other
// versions and repeatable migrations beside native ones.
func TestReadingDiscover_ReadsSQLBesideNative(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"0000000001_init.up.sql":         mapFile("SELECT 1;"),
		"0000000001_init.down.sql":       mapFile("SELECT 1;"),
		"0000000002_docs.up.docfix.json": mapFile("{}"),
		"R__view.sql":                    mapFile("SELECT 1;"),
	}
	reading := migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}

	files, err := reading.Discover(fsys)
	repeatables, repeatablesErr := reading.DiscoverRepeatables(fsys)

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 3)
	c.Assert(files[2].MigrationFormat, qt.Equals, "docfix.json")
	c.Assert(files[0].MigrationFormat, qt.Equals, "")
	c.Assert(repeatablesErr, qt.IsNil)
	c.Assert(repeatables, qt.HasLen, 1)
}

// TestReadingDiscover_FailurePath_RefusesAnUnclaimedFormat refuses, by name, a
// file shaped like a migration whose format the reading does not accept,
// rather than leaving it out of what runs.
func TestReadingDiscover_FailurePath_RefusesAnUnclaimedFormat(t *testing.T) {
	tests := []struct {
		name    string
		reading migrationfile.Reading
		file    string
		wantErr string
	}{
		{name: "no format declared", reading: migrationfile.Reading{}, file: "0000000001_init.up.docfix.json",
			wantErr: `migration file of a format that is neither SQL nor declared by the selected engine: 0000000001_init.up.docfix.json \(format "docfix.json"\)\. ` +
				`No selected engine declares a migration format\. Ptah reads a migration directory whole, so it refuses the directory rather than leave this file unapplied; ` +
				`select the engine that declares the format, or move it out of the directory`},
		{name: "another format declared", reading: migrationfile.Reading{Format: migrationfile.DirFormatPtah, MigrationFormats: []string{"docfix.bson"}},
			file:    "nested/0000000001_init.down.docfix.json",
			wantErr: `migration file of a format that is neither SQL nor declared by the selected engine: nested/0000000001_init.down.docfix.json \(format "docfix.json"\)\. The selected engine declares "docfix.bson"\. .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{"0000000001_init.up.sql": mapFile("SELECT 1;"), test.file: mapFile("{}")}

			files, err := test.reading.Discover(fsys)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorAs, new(*migrationfile.UnreadFilesError))
			c.Assert(files, qt.IsNil)
		})
	}
}

// TestDiscover_FailurePath_RefusesAnUnclaimedFormat refuses a native file in
// every reading that declares no format, the one Discover makes.
func TestDiscover_FailurePath_RefusesAnUnclaimedFormat(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{"0000000001_init.up.docfix.json": mapFile("{}"), "0000000001_init.down.docfix.json": mapFile("{}")}

	files, err := migrationfile.Discover(fsys, migrationfile.DirFormatPtah)

	var unread *migrationfile.UnreadFilesError
	c.Assert(err, qt.ErrorAs, &unread)
	c.Assert(unread.Files, qt.DeepEquals, []string{"0000000001_init.down.docfix.json", "0000000001_init.up.docfix.json"})
	c.Assert(err, qt.ErrorMatches, `migration files of a format that is neither SQL nor declared by the selected engine: .*; select the engine that declares the format, or move them out of the directory`)
	c.Assert(files, qt.IsNil)
}

// TestReadingDiscover_FailurePath_RefusesNativeFilesInAnAtlasDirectory refuses
// a native file in a directory read in the Atlas format or governed by
// atlas.sum, even under a reading that accepts every format: Atlas runs SQL
// files only, and atlas.sum covers nothing else.
func TestReadingDiscover_FailurePath_RefusesNativeFilesInAnAtlasDirectory(t *testing.T) {
	tests := []struct {
		name    string
		reading migrationfile.Reading
		fsys    fstest.MapFS
	}{
		{name: "the Atlas format", reading: migrationfile.Reading{Format: migrationfile.DirFormatAtlas, MigrationFormats: []string{"docfix.json"}},
			fsys: fstest.MapFS{"1_init.sql": mapFile("SELECT 1;"), "0000000002_docs.up.docfix.json": mapFile("{}")}},
		{name: "atlas.sum in auto mode", reading: migrationfile.Reading{AnyMigrationFormat: true},
			fsys: fstest.MapFS{"1_init.sql": mapFile("SELECT 1;"), "0000000002_docs.up.docfix.json": mapFile("{}"), "atlas.sum": mapFile("h1:x\n")}},
		{name: "beside a nested one Atlas does not read", reading: migrationfile.Reading{Format: migrationfile.DirFormatAtlas},
			fsys: fstest.MapFS{"1_init.sql": mapFile("SELECT 1;"), "0000000002_docs.up.docfix.json": mapFile("{}"), "seed/0000000001_users.up.csv": mapFile("id\n")}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := test.reading.Discover(test.fsys)

			c.Assert(err, qt.ErrorMatches, `migration file of a format that is not SQL in an Atlas-format directory: 0000000002_docs.up.docfix.json \(format "docfix.json"\)\. `+
				`An Atlas-format directory holds SQL migrations only and atlas.sum covers nothing else, so Ptah refuses the directory rather than leave this file unapplied; `+
				`keep native migrations in a Ptah-format directory, which ptah.sum covers, or move it out of the directory`)
			c.Assert(files, qt.IsNil)
		})
	}
}

// TestReadingDiscover_AtlasLeavesNestedNativeFilesAlone reads an Atlas-format
// directory whose native-shaped files sit below its top level, which Atlas
// does not read, and one holding a leftover copy of a SQL migration.
func TestReadingDiscover_AtlasLeavesNestedNativeFilesAlone(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_init.sql":                   mapFile("SELECT 1;"),
		"seed/0000000001_users.up.csv": mapFile("id\n"),
		"0000000001_init.up.sql.orig":  mapFile("SELECT 2;"),
	}

	files, err := migrationfile.Reading{Format: migrationfile.DirFormatAtlas}.Discover(fsys)

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	c.Assert(files[0].Path, qt.Equals, "1_init.sql")
}

// TestReadingDiscover_FailurePath_RefusesTwoFormatsInOneMigration refuses a
// version whose up and down files are written in different formats, and one
// with two up files in different formats.
func TestReadingDiscover_FailurePath_RefusesTwoFormatsInOneMigration(t *testing.T) {
	reading := migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}

	t.Run("up and down", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{"0000000001_a.up.sql": mapFile("SELECT 1;"), "0000000001_a.down.docfix.json": mapFile("{}")}

		files, err := reading.Discover(fsys)

		c.Assert(err, qt.ErrorMatches, `migration version 1 is written in more than one format: 0000000001_a.up.sql and 0000000001_a.down.docfix.json; write the up and down files of a migration in one format`)
		c.Assert(err, qt.ErrorAs, new(*migrationfile.MixedFormatError))
		c.Assert(files, qt.IsNil)
	})
	t.Run("two up files", func(t *testing.T) {
		c := qt.New(t)
		fsys := fstest.MapFS{"0000000001_a.up.sql": mapFile("SELECT 1;"), "0000000001_a.up.docfix.json": mapFile("{}")}

		files, err := reading.Discover(fsys)

		c.Assert(err, qt.ErrorAs, new(*migrationfile.DuplicateFileError))
		c.Assert(files, qt.IsNil)
	})
}

// TestReadingNativeFileNames names the files a reading reads as native
// migrations or refuses for their names, sorted: in a Ptah-format directory
// every native file and every top-level near miss, and in an Atlas-format one
// the native files at its top level alone. Leftover copies, test documents and
// files that are no migration are never named.
func TestReadingNativeFileNames(t *testing.T) {
	fsys := fstest.MapFS{
		"0000000001_init.up.sql":                mapFile("SELECT 1;"),
		"0000000001_init.up.sql.orig":           mapFile("SELECT 2;"),
		"0000000002_more.up.docfix.json":        mapFile("{}"),
		"seed/0000000003_users.up.csv":          mapFile("id\n"),
		"0000000004_b.UP.docfix.json":           mapFile("{}"),
		"templates/0000000005_c.UP.docfix.json": mapFile("{}"),
		"0000000006_case.up.yaml":               mapFile("cases: []"),
		"README.md":                             mapFile("notes"),
	}
	for _, test := range []struct {
		name    string
		reading migrationfile.Reading
		want    []string
	}{
		{name: "the Ptah format", reading: migrationfile.Reading{Format: migrationfile.DirFormatPtah},
			want: []string{"0000000002_more.up.docfix.json", "0000000004_b.UP.docfix.json", "seed/0000000003_users.up.csv"}},
		{name: "the Atlas format", reading: migrationfile.Reading{Format: migrationfile.DirFormatAtlas},
			want: []string{"0000000002_more.up.docfix.json"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			names, err := test.reading.NativeFileNames(fsys)

			c.Assert(err, qt.IsNil)
			c.Assert(names, qt.DeepEquals, test.want)
		})
	}
}
