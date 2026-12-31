package migrationwrite

// White-box testing required: ComposeMigrationArtifacts is the unexported step
// between planning and staging, and the property under test — that every name
// it composes is one atlas.sum covers and the loader accepts — cannot be stated
// through GenerateDiff without a dev database per layout.

import (
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/liquibaserun"
)

// TestComposeMigrationArtifactsAreCoveredAndLoadable states, over every layout
// at once, the agreement the write path depends on: a file
// [ComposeMigrationArtifacts] names must be a file
// [atlasmigrateimport.SumFileNames] covers for that layout, and the directory
// it produces must be one [atlasmigrateimport.LoadFS] reads back.
//
// Both halves matter and they fail in opposite directions. A name outside the
// covered set produces an atlas.sum that omits the migration just written, so
// the community binary's own `migrate validate` reports it as added; a
// directory the loader cannot read is one `migrate apply` refuses after this
// verb has already reported success. Stating the property over the composer
// rather than checking the two by inspection is what keeps them from drifting
// when either side moves — the same reason
// atlasmigrateimport.TestSkeletonFilesAreCoveredAndLoadable exists beside
// SkeletonFiles.
//
// The forward half is what must be covered, and the rollback half must NOT be
// on the two layouts that keep it in a file of its own: golang-migrate's
// atlas.sum covers `*.up.sql` and flyway's covers the `V…` file, which is
// measured behavior of the community binary rather than a choice made here.
func TestComposeMigrationArtifactsAreCoveredAndLoadable(t *testing.T) {
	tests := []struct {
		name    string
		format  atlasmigrateimport.Format
		files   int
		covered int
	}{
		{name: "atlas", format: atlasmigrateimport.FormatAtlas, files: 1, covered: 1},
		{name: "golang-migrate", format: atlasmigrateimport.FormatGolangMigrate, files: 2, covered: 1},
		{name: "flyway", format: atlasmigrateimport.FormatFlyway, files: 2, covered: 1},
		{name: "goose", format: atlasmigrateimport.FormatGoose, files: 1, covered: 1},
		{name: "dbmate", format: atlasmigrateimport.FormatDBMate, files: 1, covered: 1},
		{name: "liquibase", format: atlasmigrateimport.FormatLiquibase, files: 1, covered: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			artifacts, err := ComposeMigrationArtifacts(tt.format, "addcol", []string{"20240102030405"}, []MigrationFileContent{{
				SQL:               "CREATE TABLE widgets (id INTEGER);",
				DownSQL:           "DROP TABLE widgets;",
				Statements:        sqlStatements("CREATE TABLE widgets (id INTEGER)"),
				ReverseStatements: sqlStatements("DROP TABLE widgets"),
			}})
			c.Assert(err, qt.IsNil)
			c.Assert(artifacts, qt.HasLen, tt.files)

			dir := fstest.MapFS{}
			for _, artifact := range artifacts {
				dir[artifact.Name] = &fstest.MapFile{Data: artifact.Contents}
			}

			names, err := atlasmigrateimport.SumFileNames(dir, tt.format)
			c.Assert(err, qt.IsNil)
			c.Assert(names, qt.HasLen, tt.covered)
			c.Assert(names[0], qt.Equals, artifacts[0].Name)

			loaded, err := atlasmigrateimport.LoadFS(dir, "composed", tt.format)
			c.Assert(err, qt.IsNil)
			c.Assert(loaded.Entries, qt.HasLen, 1)
			c.Assert(string(loaded.Entries[0].Data), qt.Contains, "CREATE TABLE widgets")
		})
	}
}

// TestComposeMigrationArtifactsCarriesTheRollbackHalf pins that each layout's
// rollback actually reaches the file, in the shape that layout reads it from.
//
// The test above would pass on a composer that dropped the reverse entirely:
// the covered set and the loader both look only at the forward half. This is
// the arm that fails when the rollback goes missing, which is the failure the
// refusal this change removed was standing in for.
func TestComposeMigrationArtifactsCarriesTheRollbackHalf(t *testing.T) {
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		// index of the artifact carrying the rollback, and the marker that
		// proves the layout's own rollback container is present rather than the
		// SQL merely being in the file somewhere.
		artifact int
		marker   string
	}{
		{name: "golang-migrate", format: atlasmigrateimport.FormatGolangMigrate, artifact: 1, marker: "DROP TABLE widgets;"},
		{name: "flyway", format: atlasmigrateimport.FormatFlyway, artifact: 1, marker: "DROP TABLE widgets;"},
		{name: "goose", format: atlasmigrateimport.FormatGoose, artifact: 0, marker: "-- +goose Down\nDROP TABLE widgets;"},
		{name: "dbmate", format: atlasmigrateimport.FormatDBMate, artifact: 0, marker: "-- migrate:down\nDROP TABLE widgets;"},
		{name: "liquibase", format: atlasmigrateimport.FormatLiquibase, artifact: 0, marker: "--rollback DROP TABLE widgets;"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(tt.format, "addcol", []string{"20240102030405"}, []MigrationFileContent{{
				SQL:               "CREATE TABLE widgets (id INTEGER);",
				DownSQL:           "DROP TABLE widgets;",
				Statements:        sqlStatements("CREATE TABLE widgets (id INTEGER)"),
				ReverseStatements: sqlStatements("DROP TABLE widgets"),
			}})

			c.Assert(err, qt.IsNil)
			c.Assert(string(artifacts[tt.artifact].Contents), qt.Contains, tt.marker)
		})
	}
}

func TestComposeMigrationArtifacts_GooseRepresentsWholeFileNoTransaction(t *testing.T) {
	tests := []struct {
		name                 string
		sql                  string
		noTransaction        bool
		reverseNoTransaction bool
		want                 string
	}{
		{
			name: "ordinary file has no no-transaction directive",
			sql:  "CREATE TABLE widgets (id INTEGER);",
			want: "-- +goose Up\nCREATE TABLE widgets (id INTEGER);\n\n" +
				"-- +goose Down\nDROP TABLE widgets;\n",
		},
		{
			name:          "forward requirement marks the whole file",
			sql:           "-- atlas:txmode none\n\nCREATE TABLE widgets (id INTEGER);",
			noTransaction: true,
			want: "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE TABLE widgets (id INTEGER);\n\n" +
				"-- +goose Down\nDROP TABLE widgets;\n",
		},
		{
			name:                 "rollback requirement marks the whole file",
			sql:                  "CREATE TABLE widgets (id INTEGER);",
			reverseNoTransaction: true,
			want: "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE TABLE widgets (id INTEGER);\n\n" +
				"-- +goose Down\nDROP TABLE widgets;\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(
				atlasmigrateimport.FormatGoose,
				"widgets",
				[]string{"20240102030405"},
				[]MigrationFileContent{{
					SQL: test.sql, DownSQL: "DROP TABLE widgets;",
					NoTransaction: test.noTransaction, ReverseNoTransaction: test.reverseNoTransaction,
				}},
			)

			c.Assert(err, qt.IsNil)
			c.Assert(artifacts, qt.HasLen, 1)
			c.Assert(string(artifacts[0].Contents), qt.Equals, test.want)
		})
	}
}

// TestComposeMigrationArtifacts_DBMateMarksEachDirectionIndependently pins the
// half of stokaro/ptah#1630 dbmate can express and Goose cannot.
//
// dbmate keeps both directions in one file under a directive each and documents
// `transaction:false` as an option on that line, so a forward requirement and a
// rollback requirement are marked separately. Goose has only a whole-file
// directive, which is why its rows above opt the entire file out when either
// half needs it.
func TestComposeMigrationArtifacts_DBMateMarksEachDirectionIndependently(t *testing.T) {
	tests := []struct {
		name                 string
		noTransaction        bool
		reverseNoTransaction bool
		want                 string
	}{{
		name: "ordinary file carries no option on either directive",
		want: "-- migrate:up\nCREATE TABLE widgets (id INTEGER);\n\n" +
			"-- migrate:down\nDROP TABLE widgets;\n",
	}, {
		name:          "a forward requirement marks only the up directive",
		noTransaction: true,
		want: "-- migrate:up transaction:false\nCREATE TABLE widgets (id INTEGER);\n\n" +
			"-- migrate:down\nDROP TABLE widgets;\n",
	}, {
		name:                 "a rollback requirement marks only the down directive",
		reverseNoTransaction: true,
		want: "-- migrate:up\nCREATE TABLE widgets (id INTEGER);\n\n" +
			"-- migrate:down transaction:false\nDROP TABLE widgets;\n",
	}, {
		name:                 "both requirements mark both directives",
		noTransaction:        true,
		reverseNoTransaction: true,
		want: "-- migrate:up transaction:false\nCREATE TABLE widgets (id INTEGER);\n\n" +
			"-- migrate:down transaction:false\nDROP TABLE widgets;\n",
	}}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(
				atlasmigrateimport.FormatDBMate,
				"widgets",
				[]string{"20240102030405"},
				[]MigrationFileContent{{
					SQL: "CREATE TABLE widgets (id INTEGER);", DownSQL: "DROP TABLE widgets;",
					NoTransaction: test.noTransaction, ReverseNoTransaction: test.reverseNoTransaction,
				}},
			)

			c.Assert(err, qt.IsNil)
			c.Assert(artifacts, qt.HasLen, 1)
			c.Assert(string(artifacts[0].Contents), qt.Equals, test.want)
		})
	}
}

// TestComposeMigrationArtifacts_LiquibaseMarksTheChangeset pins the third
// layout that can carry the requirement, and the reason it marks a pair rather
// than a direction.
//
// Liquibase takes `runInTransaction:false` as an attribute on the changeset
// line, and this layout writes ONE changeset holding both directions, so a
// requirement on either half opts the whole changeset out. dbmate, above, marks
// each direction because it has a directive per direction to mark.
func TestComposeMigrationArtifacts_LiquibaseMarksTheChangeset(t *testing.T) {
	tests := []struct {
		name                 string
		noTransaction        bool
		reverseNoTransaction bool
		wantChangesetLine    string
	}{{
		name:              "ordinary changeset carries no attribute",
		wantChangesetLine: "--changeset atlas:20240102030405-1",
	}, {
		name:              "a forward requirement marks the changeset",
		noTransaction:     true,
		wantChangesetLine: "--changeset atlas:20240102030405-1 runInTransaction:false",
	}, {
		name:                 "a rollback requirement marks the same changeset",
		reverseNoTransaction: true,
		wantChangesetLine:    "--changeset atlas:20240102030405-1 runInTransaction:false",
	}}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(
				atlasmigrateimport.FormatLiquibase,
				"widgets",
				[]string{"20240102030405"},
				[]MigrationFileContent{{
					Statements:           sqlStatements("CREATE TABLE widgets (id INTEGER)"),
					ReverseStatements:    sqlStatements("DROP TABLE widgets"),
					NoTransaction:        test.noTransaction,
					ReverseNoTransaction: test.reverseNoTransaction,
				}},
			)

			c.Assert(err, qt.IsNil)
			c.Assert(artifacts, qt.HasLen, 1)
			c.Assert(strings.Split(string(artifacts[0].Contents), "\n")[1], qt.Equals, test.wantChangesetLine)
		})
	}
}

// TestComposeMigrationArtifacts_FlywayWritesAScriptConfigSidecar pins the
// layout whose no-transaction marker is a file rather than a line.
//
// Flyway keeps the two directions in two migration files and locates the
// setting by file name -- `V1__x.sql` is configured by `V1__x.sql.conf` -- so
// the directions are marked independently, and the sidecar is only written when
// it has something to say.
func TestComposeMigrationArtifacts_FlywayWritesAScriptConfigSidecar(t *testing.T) {
	tests := []struct {
		name                 string
		noTransaction        bool
		reverseNoTransaction bool
		wantNames            []string
	}{{
		name:      "no requirement writes no sidecar",
		wantNames: []string{"V20240102030405__widgets.sql", "U20240102030405__widgets.sql"},
	}, {
		name:          "a forward requirement configures the forward file only",
		noTransaction: true,
		wantNames: []string{
			"V20240102030405__widgets.sql", "U20240102030405__widgets.sql",
			"V20240102030405__widgets.sql.conf",
		},
	}, {
		name:                 "a rollback requirement configures the undo file only",
		reverseNoTransaction: true,
		wantNames: []string{
			"V20240102030405__widgets.sql", "U20240102030405__widgets.sql",
			"U20240102030405__widgets.sql.conf",
		},
	}, {
		name:                 "both requirements configure both files",
		noTransaction:        true,
		reverseNoTransaction: true,
		wantNames: []string{
			"V20240102030405__widgets.sql", "U20240102030405__widgets.sql",
			"V20240102030405__widgets.sql.conf", "U20240102030405__widgets.sql.conf",
		},
	}}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(
				atlasmigrateimport.FormatFlyway,
				"widgets",
				[]string{"20240102030405"},
				[]MigrationFileContent{{
					SQL: "CREATE TABLE widgets (id INTEGER);", DownSQL: "DROP TABLE widgets;",
					NoTransaction: test.noTransaction, ReverseNoTransaction: test.reverseNoTransaction,
				}},
			)

			c.Assert(err, qt.IsNil)
			names := make([]string, 0, len(artifacts))
			for _, artifact := range artifacts {
				names = append(names, artifact.Name)
			}
			c.Assert(names, qt.DeepEquals, test.wantNames)
		})
	}
}

// TestComposeMigrationArtifacts_FlywaySidecarCarriesTheDocumentedSetting keeps
// the sidecar's one line honest: Flyway reads a properties file, and a
// different spelling would be a file it silently ignores.
func TestComposeMigrationArtifacts_FlywaySidecarCarriesTheDocumentedSetting(t *testing.T) {
	c := qt.New(t)

	artifacts, err := ComposeMigrationArtifacts(
		atlasmigrateimport.FormatFlyway,
		"widgets",
		[]string{"20240102030405"},
		[]MigrationFileContent{{
			SQL: "CREATE TABLE widgets (id INTEGER);", DownSQL: "DROP TABLE widgets;",
			NoTransaction: true,
		}},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(artifacts, qt.HasLen, 3)
	c.Assert(string(artifacts[2].Contents), qt.Equals, "executeInTransaction=false\n")
}

// TestFlywaySidecarStaysOutOfTheIntegritySet is the control on the sidecar's
// one risky property.
//
// atlas.sum is the community binary's integrity file, and it was written for a
// directory that has no sidecars in it. A `.conf` that got hashed would make
// every such directory fail `migrate validate` against the binary Ptah is a
// drop-in for. The selection is by `.sql` suffix, which the sidecar does not
// have -- this pins that rather than trusting it.
func TestFlywaySidecarStaysOutOfTheIntegritySet(t *testing.T) {
	c := qt.New(t)
	dir := fstest.MapFS{
		"V20240102030405__widgets.sql":      {Data: []byte("CREATE TABLE widgets (id INTEGER);\n")},
		"U20240102030405__widgets.sql":      {Data: []byte("DROP TABLE widgets;\n")},
		"V20240102030405__widgets.sql.conf": {Data: []byte("executeInTransaction=false\n")},
	}

	names, err := atlasmigrateimport.SumFileNames(dir, atlasmigrateimport.FormatFlyway)

	c.Assert(err, qt.IsNil)
	c.Assert(names, qt.Contains, "V20240102030405__widgets.sql")
	c.Assert(names, qt.Not(qt.Contains), "V20240102030405__widgets.sql.conf")
}

// A plan split into several files keeps the caller's name in each of them. The
// suffix of a part stands alone when there is no name.
func TestComposeMigrationArtifacts_NamesThePartsOfASplitPlan(t *testing.T) {
	parts := []MigrationFileContent{
		{SQL: "SELECT 1;", Statements: sqlStatements("SELECT 1"), NameSuffix: "_transactional"},
		{SQL: "SELECT 2;", Statements: sqlStatements("SELECT 2"), NameSuffix: "_concurrent_indexes"},
	}
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		given  string
		want   []string
	}{
		{name: "atlas", format: atlasmigrateimport.FormatAtlas, given: " Add-Users ",
			want: []string{"1_Add-Users_transactional.sql", "2_Add-Users_concurrent_indexes.sql"}},
		{name: "atlas without a name", format: atlasmigrateimport.FormatAtlas,
			want: []string{"1_transactional.sql", "2_concurrent_indexes.sql"}},
		{name: "goose", format: atlasmigrateimport.FormatGoose, given: "Add-Users",
			want: []string{"1_Add-Users_transactional.sql", "2_Add-Users_concurrent_indexes.sql"}},
		{name: "goose without a name", format: atlasmigrateimport.FormatGoose,
			want: []string{"1_transactional.sql", "2_concurrent_indexes.sql"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			artifacts, err := ComposeMigrationArtifacts(tt.format, tt.given, []string{"1", "2"}, parts)

			c.Assert(err, qt.IsNil)
			var names []string
			for _, artifact := range artifacts {
				names = append(names, artifact.Name)
			}
			c.Assert(names, qt.DeepEquals, tt.want)
		})
	}
}

// TestComposeMigrationArtifactsKeepsTheAtlasLayoutUnchanged is the control on
// the whole file: the native layout's file name and bytes are what they were
// before any of this existed.
//
// It is here because the atlas branch runs on every native `migrate diff`, and
// a composer that quietly renamed or re-wrapped that file would move every
// existing migration directory while all five foreign rows above stayed green.
func TestComposeMigrationArtifactsKeepsTheAtlasLayoutUnchanged(t *testing.T) {
	c := qt.New(t)

	artifacts, err := ComposeMigrationArtifacts(
		atlasmigrateimport.FormatAtlas,
		"add col",
		[]string{"20240102030405", "20240102030406"},
		[]MigrationFileContent{
			{SQL: "SELECT 1;", NameSuffix: "_transactional"},
			{
				SQL: "-- atlas:txmode none\n\nSELECT 2;", NameSuffix: "_concurrent_indexes", DownSQL: "SELECT 3;",
				NoTransaction:        true,
				ReverseNoTransaction: true,
			},
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(artifacts, qt.DeepEquals, []PublicationArtifact{
		{Name: "20240102030405_add col_transactional.sql", Contents: []byte("SELECT 1;")},
		{
			Name:     "20240102030406_add col_concurrent_indexes.sql",
			Contents: []byte("-- atlas:txmode none\n\nSELECT 2;"),
		},
	})
}

// TestComposeMigrationArtifacts_LiquibaseRollbackIsOneLiquibaseReads pins the
// rollback lines the Liquibase layout writes, and reads them back through
// liquibaserun, which follows Liquibase 5.0.4's formatted-SQL parser: the
// changeset's rollback is the reverse plan, a line break after each line, as
// Liquibase runs it (stokaro/ptah#3752). With the `--rollback:` spelling the
// pinned community binary writes, the same reading finds no rollback at all.
func TestComposeMigrationArtifacts_LiquibaseRollbackIsOneLiquibaseReads(t *testing.T) {
	c := qt.New(t)

	artifacts, err := ComposeMigrationArtifacts(
		atlasmigrateimport.FormatLiquibase,
		"widgets",
		[]string{"20240102030405"},
		[]MigrationFileContent{{
			Statements: sqlStatements("DROP TABLE widgets"),
			ReverseStatements: sqlStatements(
				"CREATE TABLE widgets (\n  id INTEGER PRIMARY KEY,\n  name TEXT\n)",
				"CREATE INDEX widgets_name ON widgets (name)",
			),
		}},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(artifacts, qt.HasLen, 1)
	c.Assert(string(artifacts[0].Contents), qt.Equals, "--liquibase formatted sql\n"+
		"--changeset atlas:20240102030405-1\n"+
		"DROP TABLE widgets;\n"+
		"--rollback CREATE TABLE widgets (\n"+
		"--rollback   id INTEGER PRIMARY KEY,\n"+
		"--rollback   name TEXT\n"+
		"--rollback );\n"+
		"--rollback CREATE INDEX widgets_name ON widgets (name);\n")
	read, err := liquibaserun.ReadFormattedSQL(artifacts[0].Name, string(artifacts[0].Contents))
	c.Assert(err, qt.IsNil)
	c.Assert(read.Changesets, qt.HasLen, 1)
	c.Assert(read.Changesets[0].Body, qt.DeepEquals, []string{"DROP TABLE widgets;", ""})
	c.Assert(read.Changesets[0].Rollback.Kind(), qt.Equals, liquibaserun.SQLRollback)
	rollback, err := read.Changesets[0].Rollback.SQL()
	c.Assert(err, qt.IsNil)
	c.Assert(rollback, qt.Equals, "CREATE TABLE widgets (\n  id INTEGER PRIMARY KEY,\n  name TEXT\n);\n"+
		"CREATE INDEX widgets_name ON widgets (name);")
}

// TestComposeMigrationArtifacts_LiquibaseEndsANoteWithoutASemicolon holds the
// Liquibase layout to the rule every script writer follows: a statement that is
// only a comment -- the planner's note after it drops a table's last RLS policy
// -- is written without a semicolon, in the changeset and in its rollback lines
// alike (stokaro/ptah#3903). The executable statements keep theirs.
func TestComposeMigrationArtifacts_LiquibaseEndsANoteWithoutASemicolon(t *testing.T) {
	c := qt.New(t)
	note := "-- NOTE: RLS policies were removed from table site_media_settings - verify if RLS should be disabled"

	artifacts, err := ComposeMigrationArtifacts(
		atlasmigrateimport.FormatLiquibase,
		"removed",
		[]string{"20240102030405"},
		[]MigrationFileContent{{
			SQL:        "DROP POLICY p ON t;\n" + note + "\n",
			DownSQL:    "CREATE POLICY p ON t;\n" + note + "\n",
			Statements: sqlStatements("DROP POLICY p ON t", note),
			ReverseStatements: sqlStatements(
				"CREATE POLICY p ON t",
				note,
			),
		}},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(artifacts, qt.HasLen, 1)
	contents := string(artifacts[0].Contents)
	c.Assert(contents, qt.Contains, "DROP POLICY p ON t;\n"+note+"\n")
	c.Assert(contents, qt.Contains, "--rollback CREATE POLICY p ON t;\n--rollback "+note+"\n")
	c.Assert(contents, qt.Not(qt.Contains), note+";")
}

// TestComposeMigrationArtifacts_EveryLayoutCarriesTheRoundingCheck composes a
// file that carries a rounding check in every layout and reads it back through
// [atlasmigrateimport.LoadFS], the conversion `migrate apply` runs a foreign
// directory through. The migration apply executes keeps the check ahead of the
// statement, so apply evaluates it on the rows the change would round. The
// Liquibase layout composes its file from the statements, so it writes the
// check from Checks after the changeset line (stokaro/ptah#7501).
func TestComposeMigrationArtifacts_EveryLayoutCarriesTheRoundingCheck(t *testing.T) {
	const check = "-- +ptah check kind=rounded-values name=\"t.n\" assert=\"SELECT 1\"\n"
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		marker string
	}{
		{name: "atlas", format: atlasmigrateimport.FormatAtlas, marker: check + "\nALTER TABLE t"},
		{name: "golang-migrate", format: atlasmigrateimport.FormatGolangMigrate, marker: check + "\nALTER TABLE t"},
		{name: "flyway", format: atlasmigrateimport.FormatFlyway, marker: check + "\nALTER TABLE t"},
		{name: "goose", format: atlasmigrateimport.FormatGoose, marker: "-- +goose Up\n" + check + "\nALTER TABLE t"},
		{name: "dbmate", format: atlasmigrateimport.FormatDBMate, marker: "-- migrate:up\n" + check + "\nALTER TABLE t"},
		{name: "liquibase", format: atlasmigrateimport.FormatLiquibase, marker: "-1\n" + check + "ALTER TABLE t"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			artifacts, err := ComposeMigrationArtifacts(tt.format, "round", []string{"20240102030405"}, []MigrationFileContent{{
				SQL:               check + "\nALTER TABLE t ALTER COLUMN n TYPE numeric(8,1);",
				Checks:            check,
				DownSQL:           "ALTER TABLE t ALTER COLUMN n TYPE numeric(8,3);",
				Statements:        sqlStatements("ALTER TABLE t ALTER COLUMN n TYPE numeric(8,1)"),
				ReverseStatements: sqlStatements("ALTER TABLE t ALTER COLUMN n TYPE numeric(8,3)"),
			}})
			c.Assert(err, qt.IsNil)
			dir := fstest.MapFS{}
			for _, artifact := range artifacts {
				dir[artifact.Name] = &fstest.MapFile{Data: artifact.Contents}
			}

			loaded, err := atlasmigrateimport.LoadFS(dir, "composed", tt.format)

			c.Assert(err, qt.IsNil)
			c.Assert(string(artifacts[0].Contents), qt.Contains, tt.marker)
			c.Assert(loaded.Entries, qt.HasLen, 1)
			c.Assert(string(loaded.Entries[0].Data), qt.Matches, `(?s).*`+regexp.QuoteMeta(check)+`.*ALTER TABLE t ALTER COLUMN n TYPE numeric\(8,1\).*`)
		})
	}
}
