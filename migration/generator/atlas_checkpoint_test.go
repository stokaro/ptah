package generator_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migrationsnapshot"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrator"
)

func TestAtlasCheckpointArtifact_DirectiveIsTheFirstLine(t *testing.T) {
	c := qt.New(t)

	name, contents := generator.AtlasCheckpointArtifact(20250801000003, "snapshot", "CREATE TABLE users (id integer);")

	c.Assert(name, qt.Equals, "20250801000003_snapshot.sql")
	// The reader honors the directive only on line 1. Asserting the whole
	// prefix, not just that the directive appears somewhere, is what separates
	// a correct file from one with a provenance header pushed in front of it.
	c.Assert(strings.HasPrefix(contents, "-- atlas:checkpoint\n\n"), qt.IsTrue, qt.Commentf("contents=%q", contents))
	c.Assert(contents, qt.Equals, "-- atlas:checkpoint\n\nCREATE TABLE users (id integer);\n")
}

func TestAtlasCheckpointArtifact_LeadingBlankLinesDoNotDisplaceTheDirective(t *testing.T) {
	c := qt.New(t)

	// A body that already starts with newlines is the input that separates
	// "trim then prepend" from a naive concatenation, which would leave the
	// directive followed by two blank lines — still valid — or, if the body were
	// placed first, would silently produce a non-checkpoint.
	_, contents := generator.AtlasCheckpointArtifact(1, "x", "\n\nCREATE TABLE t (id integer);\n\n")

	c.Assert(contents, qt.Equals, "-- atlas:checkpoint\n\nCREATE TABLE t (id integer);\n")
	firstLine, _, _ := strings.Cut(contents, "\n")
	c.Assert(firstLine, qt.Equals, "-- atlas:checkpoint")
}

// TestAtlasCheckpointArtifact_SpellsNoTransactionAsTxModeNone pins that an up
// body the generator marked no_transaction is written with
// `-- atlas:txmode none` in the directive block, after the checkpoint
// directive, and without the Ptah spelling: the migrator refuses the body in
// transaction mode file, and an Atlas-layout file names the mode the Atlas way.
func TestAtlasCheckpointArtifact_SpellsNoTransactionAsTxModeNone(t *testing.T) {
	c := qt.New(t)

	_, contents := generator.AtlasCheckpointArtifact(1, "x", "-- +ptah no_transaction\n-- generated\nCREATE VIEW v AS SELECT 1;\n")

	c.Assert(contents, qt.Equals, "-- atlas:checkpoint\n-- atlas:txmode none\n\n-- generated\nCREATE VIEW v AS SELECT 1;\n")
}

func TestAtlasCheckpointArtifact_NamesAndDescriptions(t *testing.T) {
	tests := []struct {
		name        string
		version     int64
		description string
		want        string
	}{
		{
			// Atlas was measured to write <version>_checkpoint.sql for an
			// unnamed checkpoint, not the bare <version>.sql that `migrate new`
			// falls back to.
			name:        "empty description falls back to checkpoint",
			version:     20250801000003,
			description: "",
			want:        "20250801000003_checkpoint.sql",
		},
		{
			name:        "spaces become hyphens",
			version:     7,
			description: "my snapshot",
			want:        "7_my-snapshot.sql",
		},
		{
			name:        "characters outside the Atlas name set are dropped",
			version:     7,
			description: "we/ird:name!",
			want:        "7_weirdname.sql",
		},
		{
			// A description that sanitizes away entirely must still not produce
			// the bare <version>.sql form.
			name:        "description that sanitizes to nothing falls back too",
			version:     7,
			description: "///",
			want:        "7_checkpoint.sql",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			name, _ := generator.AtlasCheckpointArtifact(tt.version, tt.description, "SELECT 1;")
			c.Assert(name, qt.Equals, tt.want)
		})
	}
}

func TestWriteAtlasCheckpointFileWithOptions_RefusesChangedAuthorizedHistory(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	prior := filepath.Join(dir, "20250801000001_init.sql")
	c.Assert(os.WriteFile(prior, []byte("CREATE TABLE original (id integer);\n"), 0o600), qt.IsNil)
	authorized, err := migrationsnapshot.CaptureDirectory(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(prior, []byte("CREATE TABLE tampered (id integer);\n"), 0o600), qt.IsNil)

	_, err = generator.WriteAtlasCheckpointFileWithOptions(
		dir,
		20250801000003,
		"snapshot",
		"CREATE TABLE original (id integer);",
		generator.CheckpointWriteOptions{AuthorizedMigrationsFS: authorized},
	)

	c.Assert(err, qt.ErrorIs, generator.ErrMigrationDirectoryChanged)
	matches, globErr := filepath.Glob(filepath.Join(dir, "*_snapshot.sql"))
	c.Assert(globErr, qt.IsNil)
	c.Assert(matches, qt.HasLen, 0)
	_, statErr := os.Stat(filepath.Join(dir, "atlas.sum"))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestResolveAtlasCheckpointVersion_BumpsPastFutureDatedHistory(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()

	// A directory whose newest migration is dated far in the future: a plain
	// "now()" would sort BEFORE it and produce a checkpoint that does not cover
	// the history. This is the fixture where the two candidate rules diverge.
	c.Assert(os.WriteFile(filepath.Join(dir, "29990101000000_future.sql"),
		[]byte("SELECT 1;\n"), 0o600), qt.IsNil)

	version := generator.ResolveAtlasCheckpointVersion(dir)
	c.Assert(version, qt.Equals, int64(29990101000001))
}

func TestResolveAtlasCheckpointVersion_UsesTimestampOnOrdinaryHistory(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20250801000001_init.sql"),
		[]byte("SELECT 1;\n"), 0o600), qt.IsNil)

	// With a past-dated history the version is a current timestamp, not
	// "newest + 1" — that is the ptah counter, and using it here would produce
	// 20250801000002, which this bound excludes.
	version := generator.ResolveAtlasCheckpointVersion(dir)
	c.Assert(version > 20260101000000, qt.IsTrue, qt.Commentf("version=%d", version))
	// 14 digits is the Atlas timestamp width, and specifically not the 10-digit
	// ptah width that format auto-detection refuses to read as Atlas.
	c.Assert(strconv.FormatInt(version, 10), qt.HasLen, 14)
}

// The tag stands on the line of the directive, and a directive that follows it
// keeps its place. The migration reader takes the file for a checkpoint, which
// is what the accepted words are for.
func TestRenderAtlasCheckpoint_StoresTheTag(t *testing.T) {
	tests := []struct {
		name  string
		tag   string
		upSQL string
		want  string
	}{
		{name: "no tag", upSQL: "SELECT 1;", want: "-- atlas:checkpoint\n\nSELECT 1;\n"},
		{name: "a version", tag: "v1.0", upSQL: "SELECT 1;", want: "-- atlas:checkpoint v1.0\n\nSELECT 1;\n"},
		{name: "a path", tag: "release/2026-11", upSQL: "SELECT 1;", want: "-- atlas:checkpoint release/2026-11\n\nSELECT 1;\n"},
		{name: "with a transaction mode", tag: "v1", upSQL: "-- +ptah no_transaction\nSELECT 1;",
			want: "-- atlas:checkpoint v1\n-- atlas:txmode none\n\nSELECT 1;\n"},
		{name: "an empty body", tag: "v1", want: "-- atlas:checkpoint v1\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			name, contents, err := generator.RenderAtlasCheckpoint(7, "", tt.upSQL, generator.CheckpointWriteOptions{Tag: tt.tag})
			c.Assert(err, qt.IsNil)
			checkpoint, err := migrator.AtlasCheckpointFromSQL(name, contents)

			c.Assert(err, qt.IsNil)
			c.Assert(name, qt.Equals, "7_checkpoint.sql")
			c.Assert(contents, qt.Equals, tt.want)
			c.Assert(checkpoint, qt.IsTrue)
		})
	}
}

// A word the reader would not take for a tag would turn the written file into an
// ordinary migration, so nothing is written for one.
func TestCheckpointTag_FailurePath(t *testing.T) {
	for _, tag := range []string{"two words", "v1.", "-v1", "v1\nDROP TABLE users", "версия"} {
		t.Run(strconv.Quote(tag), func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()

			_, err := generator.WriteAtlasCheckpointFileWithOptions(dir, 7, "", "SELECT 1;", generator.CheckpointWriteOptions{Tag: tag})

			c.Assert(err, qt.ErrorMatches, `invalid checkpoint tag .*: a tag is one word .*`)
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 0)
		})
	}

	t.Run("the reversible pair", func(t *testing.T) {
		c := qt.New(t)

		_, _, err := generator.WriteCheckpointFilesWithOptions(c.TempDir(), 7, "cp", "SELECT 1;", "SELECT 2;", generator.CheckpointWriteOptions{Tag: "v1"})

		c.Assert(err, qt.ErrorMatches, `checkpoint tag "v1": the reversible checkpoint pair stores no tag`)
	})
}
