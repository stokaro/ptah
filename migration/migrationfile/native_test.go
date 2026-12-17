package migrationfile_test

import (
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
// rather than leaving it out of what runs. A backup of a SQL migration has
// that shape too.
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
		{name: "a SQL backup", reading: migrationfile.Reading{MigrationFormats: []string{"docfix.json"}}, file: "0000000001_init.up.sql.bak",
			wantErr: `migration file of a format that is neither SQL nor declared by the selected engine: 0000000001_init.up.sql.bak \(format "sql.bak"\)\. .*`},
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
