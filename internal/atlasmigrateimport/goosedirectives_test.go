package atlasmigrateimport_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
)

// TestLoadFSDirectiveSectionParsing_HappyPath pins the goose and dbmate
// directive parsers against behavior measured on the pinned community binary
// (v1.3.0), file by file and byte for byte.
//
// The byte assertions are not decoration. `migrate import` writes these bytes and
// then hashes them into atlas.sum, so a body that differs by one blank line makes
// the two tools disagree about a directory both call clean — which is worse than
// the refusal it replaces. Every expected body below was read back from the
// community binary's own converted output.
//
// The files this parser refuses are in
// TestLoadFSDirectiveSectionParsing_FailurePath.
func TestLoadFSDirectiveSectionParsing_HappyPath(t *testing.T) {
	const widgets = "CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n"

	tests := []struct {
		name     string
		format   atlasmigrateimport.Format
		file     string
		wantBody string
	}{
		{
			// #981 proper. The community binary executes such a file's bytes
			// verbatim and records the revision honestly; a file with no
			// directives has no rollback section that could leak onto the apply
			// path, so refusing it protected nothing.
			name:     "goose file with no directives is the migration",
			format:   atlasmigrateimport.FormatGoose,
			file:     widgets,
			wantBody: widgets,
		},
		{
			// Pins trimSQL rather than normalizeSQL for the verbatim path: the
			// community binary converts these 83 bytes to 83 bytes, keeping the
			// blank line. normalizeSQL would drop it and produce a different
			// atlas.sum for a directory the other tool calls clean.
			name:     "goose file with no directives keeps interior blank lines",
			format:   atlasmigrateimport.FormatGoose,
			file:     "CREATE TABLE a (id INTEGER PRIMARY KEY);\n\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\n\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
		},
		{
			// The up body starts at the FILE START, not at the Up directive.
			// A parser starting at the Up directive drops this CREATE silently
			// while exiting 0.
			name:     "goose keeps SQL written above the Up directive",
			format:   atlasmigrateimport.FormatGoose,
			file:     "CREATE TABLE pre (id INTEGER PRIMARY KEY);\n-- +goose Up\n" + widgets,
			wantBody: "CREATE TABLE pre (id INTEGER PRIMARY KEY);\n" + widgets,
		},
		{
			// NO TRANSACTION cannot open or close a section, so its source line
			// is consumed as metadata. The Atlas header is the execution metadata
			// the converted view needs to honor that whole-file requirement.
			name:     "goose translates a NO TRANSACTION directive",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose NO TRANSACTION\n-- +goose Up\n" + widgets,
			wantBody: "-- atlas:txmode none\n\n" + widgets,
		},
		{
			name:     "goose translates NO TRANSACTION without section markers",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose NO TRANSACTION\n" + widgets,
			wantBody: "-- atlas:txmode none\n\n" + widgets,
		},
		{
			// Goose recognizes its whole-file execution annotation before
			// statement-block handling. Ptah must consume it as metadata here too.
			name:   "goose translates NO TRANSACTION inside a statement block",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\n-- +goose StatementBegin\n" +
				"-- +goose NO TRANSACTION\nSELECT 1;\n-- +goose StatementEnd\n",
			wantBody: "-- atlas:txmode none\n\nSELECT 1;\n",
		},
		{
			name:     "goose keeps an unrecognized +goose line in the body",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Frobnicate\n" + widgets,
			wantBody: "-- +goose Frobnicate\n" + widgets,
		},
		{
			// Goose has no such annotation, and neither has the community
			// binary, which refuses the file where a Down follows. With no
			// other marker the whole file is the migration on both.
			name:     "goose keeps an Up with words after it as a comment",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Up extra\n" + widgets,
			wantBody: "-- +goose Up extra\n" + widgets,
		},
		{
			// The separator is any run of whitespace, not one literal space.
			// Measured on the community binary: `-- +goose  Down` and
			// `-- +goose<TAB>Down` behave identically to the single-space form
			// -- same statement count, same resulting tables -- so the section
			// is parsed in all three.
			//
			// Treating a spaced Down as a comment could execute the rollback
			// as part of the up migration.
			name:     "goose accepts extra whitespace before the directive name",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose  Up\n" + widgets,
			wantBody: widgets,
		},
		{
			// The variant that made this worth fixing rather than tolerating.
			// A tab-separated directive was invisible, so the file looked
			// directive-free and the raw-SQL path executed it whole -- table
			// created by Up, then DROPPED by a Down section Ptah never saw.
			name:     "goose accepts a tab before the directive name",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose\tUp\n" + widgets,
			wantBody: widgets,
		},
		{
			// An intentionally empty migration is legitimate. The community
			// binary records it as an applied revision with 0 statements, so
			// dropping it from the converted directory and from
			// atlas_schema_revisions while exiting 0 is the defect.
			name:     "goose empty up section is an entry, not a skip",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Up\n",
			wantBody: "",
		},
		{
			// Well-formed control: must keep working, and the down section must
			// not reach the up SQL.
			name:     "goose well-formed Up and Down keeps only the up section",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Up\n" + widgets + "-- +goose Down\nDROP TABLE widgets;\n",
			wantBody: widgets,
		},
		{
			name:   "goose statement block body survives with its internal semicolons",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n" +
				"-- +goose StatementEnd\n-- +goose Down\nDROP TABLE a;\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
		},
		{
			// Preserve the boundary between the forward and rollback sections.
			name:     "goose accepts mixed whitespace before both section names",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose  Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose \tDown\nDROP TABLE a;\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
		},
		{
			name:     "goose reads a lowercase down",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose down\nDROP TABLE a;\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
		},
		{
			name:     "goose reads UP and a Down without a blank after the dashes",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose UP\n" + widgets + "--+goose Down\nDROP TABLE widgets;\n",
			wantBody: widgets,
		},
		{
			// The community binary leaves the down section unread as well.
			name:   "goose leaves the markers of the down section unread",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\n" + widgets + "-- +goose Down\nDROP TABLE widgets;\n-- +goose StatementEnd\n-- +goose Down\n" +
				"-- +goose StatementBegin\n-- +goose Frobnicate\nSELECT 1;\n",
			wantBody: widgets,
		},
		{
			name:     "goose takes a block without an end",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose Up\n-- +goose StatementBegin\n" + widgets,
			wantBody: widgets,
		},
		{
			// The file has no section, and its text is not the text that runs.
			name:     "goose replaces the escape of an ENVSUB section without an Up",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose ENVSUB ON\nINSERT INTO a VALUES ('$$');\n",
			wantBody: "INSERT INTO a VALUES ('$');\n",
		},
		{
			// Above Up no section is open, so prose that starts with a
			// directive-looking token changes nothing, and the community binary
			// runs the file.
			name:     "goose leaves prose after +goose alone",
			format:   atlasmigrateimport.FormatGoose,
			file:     "-- +goose up to date\n" + widgets,
			wantBody: "-- +goose up to date\n" + widgets,
		},
		{
			// The annotations are the only boundary a block needs in Goose. The
			// community binary writes the semicolon as well.
			name:   "goose ends each statement block",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE a (id INTEGER PRIMARY KEY)\n-- +goose StatementEnd\n" +
				"-- +goose StatementBegin\nCREATE TABLE b (id INTEGER PRIMARY KEY)\n-- +goose StatementEnd\n" +
				"-- +goose Down\n-- +goose StatementBegin\nDROP TABLE a\n-- +goose StatementEnd\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
		},
		{
			name:     "goose reads NO TRANSACTION in any letter case",
			format:   atlasmigrateimport.FormatGoose,
			file:     "--+goose no transaction\n-- +goose Up\n" + widgets,
			wantBody: "-- atlas:txmode none\n\n" + widgets,
		},
		{
			// Only a rollback section below could hold a reference here, and an
			// up-only conversion does not carry it.
			name:   "goose keeps a reference outside ENVSUB",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\nINSERT INTO a VALUES ('${region}');\n" +
				"-- +goose Down\n-- +goose ENVSUB ON\nDELETE FROM a WHERE region = '${region}';\n",
			wantBody: "INSERT INTO a VALUES ('${region}');\n",
		},
		{
			name:     "dbmate directives without a blank after the dashes",
			format:   atlasmigrateimport.FormatDBMate,
			file:     "--migrate:up\n" + widgets + "--migrate:down\nDROP TABLE widgets;\n",
			wantBody: widgets,
		},
		{
			name:     "dbmate keeps a comment that starts with migrate:",
			format:   atlasmigrateimport.FormatDBMate,
			file:     "-- migrate:up\n-- migrate: the widgets\n" + widgets + "-- migrate:down\nDROP TABLE widgets;\n",
			wantBody: "-- migrate: the widgets\n" + widgets,
		},
		{
			// The community binary leaves the second pair out.
			name:   "dbmate runs both up sections",
			format: atlasmigrateimport.FormatDBMate,
			file: "-- migrate:up\nCREATE TABLE a (id INTEGER PRIMARY KEY)\n-- migrate:down\nDROP TABLE a;\n" +
				"-- migrate:up\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n-- migrate:down\nDROP TABLE b;\n",
			wantBody: "CREATE TABLE a (id INTEGER PRIMARY KEY);\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
		},
		{
			name:   "dbmate transaction:false on the first of two up sections",
			format: atlasmigrateimport.FormatDBMate,
			file: "-- migrate:up transaction:false\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- migrate:down\nDROP TABLE a;\n" +
				"-- migrate:up\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n-- migrate:down\nDROP TABLE b;\n",
			wantBody: "-- atlas:txmode none\n\nCREATE TABLE a (id INTEGER PRIMARY KEY);\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
		},
		{
			// An empty up SECTION is legitimate and is recorded, exactly as the
			// community binary records it. A dbmate file with no up directive at
			// all is refused instead; see the failure-path test.
			name:     "dbmate empty up section is an entry, not a skip",
			format:   atlasmigrateimport.FormatDBMate,
			file:     "-- migrate:up\n-- migrate:down\nDROP TABLE a;\n",
			wantBody: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			source := fstest.MapFS{
				"1_init.sql": &fstest.MapFile{Data: []byte(tt.file)},
			}

			loaded, err := atlasmigrateimport.LoadFS(source, "migrations", tt.format)

			c.Assert(err, qt.IsNil)
			c.Assert(loaded.Entries, qt.HasLen, 1)
			c.Assert(string(loaded.Entries[0].Data), qt.Equals, tt.wantBody)
		})
	}
}

// TestLoadFSDirectiveSectionParsing_FailurePath pins the files the parsers
// refuse, and the refusals split into two kinds. The distinction is the whole
// point of the change:
//
//   - out-of-order directives, where the community binary ALSO refuses.
//     Accepting and executing these violates the never-looser half of the
//     parity rule, on the same function #981 asked to change.
//   - misspelled directives and a dbmate file with no up directive, where the
//     community binary exits 0. Those are deliberate divergences; see the doc
//     comments on gooseUpSQL and dbmateUpSQL for what it does instead.
//
// The files these same parsers convert are in
// TestLoadFSDirectiveSectionParsing_HappyPath, which is what keeps a refusal
// here from being satisfiable by a parser that refuses everything.
func TestLoadFSDirectiveSectionParsing_FailurePath(t *testing.T) {
	const widgets = "CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n"

	tests := []struct {
		name    string
		format  atlasmigrateimport.Format
		file    string
		wantErr string
	}{
		// --- out-of-order directives: the community binary refuses these too ---
		{
			name:    "goose refuses Down before any Up",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Down\nDROP TABLE widgets;\n-- +goose Up\n" + widgets,
			wantErr: `migration file 1_init\.sql line 1: -- \+goose Down stands above -- \+goose Up`,
		},
		{
			name:    "goose refuses a second Up",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose Up\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
			wantErr: `migration file 1_init\.sql line 3: a Goose migration has one -- \+goose Up`,
		},
		{
			name:    "goose refuses StatementEnd with no StatementBegin",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose StatementEnd\n",
			wantErr: `migration file 1_init\.sql line 3: -- \+goose StatementEnd has no -- \+goose StatementBegin above it`,
		},
		{
			name:    "goose refuses StatementBegin outside a section",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose StatementBegin\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose StatementEnd\n",
			wantErr: `migration file 1_init\.sql line 1: -- \+goose StatementBegin stands above -- \+goose Up`,
		},
		{
			// Directives are parsed inside StatementBegin blocks, not passed
			// through: the community binary refuses this too.
			name:   "goose refuses a section directive inside a StatementBegin block",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n" +
				"-- +goose StatementBegin\n-- +goose Up\nSELECT 1;\n-- +goose StatementEnd\n",
			wantErr: `migration file 1_init\.sql line 4: -- \+goose Up stands inside the -- \+goose StatementBegin block of line 3; .*`,
		},
		{
			name:    "goose refuses a Down below an Up with words after it",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up extra\n" + widgets + "-- +goose Down\nDROP TABLE widgets;\n",
			wantErr: `migration file 1_init\.sql line 3: -- \+goose Down stands above -- \+goose Up`,
		},
		{
			name:    "goose refuses a Down below an indented Up",
			format:  atlasmigrateimport.FormatGoose,
			file:    "  -- +goose Up\n" + widgets + "-- +goose Down\nDROP TABLE widgets;\n",
			wantErr: `migration file 1_init\.sql line 3: -- \+goose Down stands above -- \+goose Up`,
		},
		{
			name:    "goose refuses an Up that a byte order mark hides",
			format:  atlasmigrateimport.FormatGoose,
			file:    "\ufeff-- +goose Up\n" + widgets + "-- +goose Down\nDROP TABLE widgets;\n",
			wantErr: `migration file 1_init\.sql line 1: the file starts with a byte order mark, .*`,
		},

		// --- deliberate divergences: the community binary exits 0 on these ---
		{
			// Goose and the community binary read a comment and run "DROP TABLE
			// a;" as part of the up migration.
			name:    "goose refuses a Down behind a prefix in another letter case",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +Goose Down\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: Goose reads "-- \+Goose Down" as a comment, .*`,
		},
		{
			// The community binary runs "DROP TABLE a;" on this row and the next.
			name:    "goose refuses an indented Down",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n  -- +goose Down\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: Goose refuses the annotation "-- \+goose Down", because it is indented`,
		},
		{
			name:    "goose refuses a Down with words after it",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose Down extra\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: Goose has no annotation "-- \+goose Down extra"; .*`,
		},
		{
			name:    "goose refuses a misspelled Down in an open section",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- +goose Dwon\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: Goose has no annotation "-- \+goose Dwon"; .*`,
		},
		{
			// The community binary runs the first up section and leaves the
			// second out, with exit 0.
			name:   "goose refuses an Up after a Down",
			format: atlasmigrateimport.FormatGoose,
			file: "-- +goose Up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n" +
				"-- +goose Down\nDROP TABLE a;\n-- +goose Up\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n",
			wantErr: `migration file 1_init\.sql line 5: a Goose migration has one -- \+goose Up`,
		},
		{
			name:    "goose refuses a variable in an ENVSUB section",
			format:  atlasmigrateimport.FormatGoose,
			file:    "-- +goose Up\n-- +goose ENVSUB ON\nINSERT INTO a VALUES ('${region}');\n",
			wantErr: `migration file 1_init\.sql line 3: Goose replaces \$\{region\} with a value from the environment, .*`,
		},
		{
			// dbmate starts the down section here. The community binary runs
			// the rollback, with exit 0.
			name:    "dbmate refuses a directive in upper case",
			format:  atlasmigrateimport.FormatDBMate,
			file:    "-- migrate:up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- MIGRATE:DOWN\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: dbmate reads "-- MIGRATE:DOWN" as a comment, .*`,
		},
		{
			// The community binary runs the rollback, with exit 0.
			name:    "dbmate refuses a misspelled down directive",
			format:  atlasmigrateimport.FormatDBMate,
			file:    "-- migrate:up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n-- migrate:down;\nDROP TABLE a;\n",
			wantErr: `migration file 1_init\.sql line 3: dbmate has no directive "-- migrate:down;", .*`,
		},
		{
			// The community binary leaves the statement out, with exit 0.
			name:    "dbmate refuses SQL above the first directive",
			format:  atlasmigrateimport.FormatDBMate,
			file:    widgets + "-- migrate:up\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n",
			wantErr: `migration file 1_init\.sql line 2: SQL stands above the first "-- migrate:up", .*`,
		},
		{
			// Measured: the community binary exits 0, records revision 1 with
			// 0/0 statements and creates nothing, and `migrate import` writes a
			// ZERO-BYTE file over the 47 authored bytes. Ptah keeps refusing.
			name:    "dbmate refuses a file with no migrate:up directive",
			format:  atlasmigrateimport.FormatDBMate,
			file:    widgets,
			wantErr: `migration file 1_init\.sql carries no "-- migrate:up" directive.*`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			source := fstest.MapFS{
				"1_init.sql": &fstest.MapFile{Data: []byte(tt.file)},
			}

			_, err := atlasmigrateimport.LoadFS(source, "migrations", tt.format)

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}
}
