package adoptpreflight_test

import (
	"context"
	"io/fs"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/adoptpreflight"
	"ptah.run/internal/migrateops"
	"ptah.run/internal/revisiontable"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// project is a migration directory and its format.
type project struct {
	files  fstest.MapFS
	format migrationfile.DirFormat
}

// fsys returns the files, and a nil file system for a project that names no
// directory.
func (p project) fsys() fs.FS {
	if p.files == nil {
		return nil
	}
	return p.files
}

// pairs returns a native directory with the named migrations. Each creates two
// tables, so a run can stop between its statements.
func pairs(versions ...string) project {
	files := make(fstest.MapFS)
	for _, version := range versions {
		files["000000000"+version+"_t.up.sql"] = &fstest.MapFile{Data: []byte(
			"CREATE TABLE a" + version + " (id INTEGER);\nCREATE TABLE b" + version + " (id INTEGER);\n")}
		files["000000000"+version+"_t.down.sql"] = &fstest.MapFile{Data: []byte(
			"DROP TABLE b" + version + ";\nDROP TABLE a" + version + ";\n")}
	}
	return project{files: files, format: migrationfile.DirFormatPtah}
}

// atlasFiles returns an Atlas directory with the named migrations and its
// atlas.sum.
func atlasFiles(c *qt.C, versions ...string) project {
	c.Helper()
	files := make(fstest.MapFS)
	for _, version := range versions {
		files["2024010"+version+"000000_t.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE a" + version + " (id INTEGER);\n")}
	}
	name, contents, err := migrateops.ComputeRehash(files, ".", migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	files[name] = &fstest.MapFile{Data: contents}
	return project{files: files, format: migrationfile.DirFormatAtlas}
}

func runner(c *qt.C, conn *dbschema.DatabaseConnection, from project, layout migrator.RevisionTableFormat) *migrator.Migrator {
	c.Helper()
	m, err := migrator.NewFSMigrator(conn, from.files, migrator.WithMigrationDirFormat(from.format))
	c.Assert(err, qt.IsNil)
	return m.WithRevisionTableFormat(layout)
}

// adopt records the migrations of from in the layout, runs the statements, and
// asks the preflight what it makes of the database.
func adopt(
	c *qt.C,
	layout migrator.RevisionTableFormat,
	from project,
	record func(context.Context, *migrator.Migrator) error,
	statements []string,
	declared adoptpreflight.Options,
) adoptpreflight.Report {
	c.Helper()
	url := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "adopted.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	c.Assert(record(c.Context(), runner(c, conn, from, layout)), qt.IsNil)
	for _, statement := range statements {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	declared.Conn, declared.DatabaseURL = conn, url

	report, err := adoptpreflight.Analyze(c.Context(), declared)

	c.Assert(err, qt.IsNil)
	return report
}

// finding returns the finding of a dimension that has the worst severity. The
// representation can have a finding for the layout and one for its columns.
func finding(c *qt.C, report adoptpreflight.Report, dimension string) adoptpreflight.Finding {
	c.Helper()
	rank := map[adoptpreflight.Severity]int{
		adoptpreflight.SeverityOK: 1, adoptpreflight.SeverityAction: 2, adoptpreflight.SeverityRefuse: 3,
	}
	var worst adoptpreflight.Finding
	for _, candidate := range report.Findings {
		if candidate.Dimension == dimension && rank[candidate.Severity] > rank[worst.Severity] {
			worst = candidate
		}
	}
	c.Assert(worst.Dimension, qt.Equals, dimension, qt.Commentf("%+v", report.Findings))
	return worst
}

// The ways a fixture writes its history.
func migrated(ctx context.Context, m *migrator.Migrator) error { return m.MigrateUp(ctx) }
func baselined(ctx context.Context, m *migrator.Migrator) error {
	return m.Baseline(ctx, 2)
}
func unwritten(context.Context, *migrator.Migrator) error { return nil }

// Each row is one answer of the preflight: what a dimension finds, what it asks
// for, and whether native Ptah may take over. A wrong "ready" runs migrations
// twice, or takes a half-applied one as finished.
func TestAnalyze_FindingsDecideTheAnswer(t *testing.T) {
	const (
		native = migrator.RevisionTableFormatPtah
		atlas  = migrator.RevisionTableFormatAtlas

		ok     = adoptpreflight.SeverityOK
		action = adoptpreflight.SeverityAction
		refuse = adoptpreflight.SeverityRefuse
	)
	c := qt.New(t)
	both := pairs("1", "2")
	tests := []struct {
		name string
		// layout, from and record write the history, and statements change it.
		layout     migrator.RevisionTableFormat
		from       project
		record     func(context.Context, *migrator.Migrator) error
		statements []string
		// directory, declared and table are what the project names.
		directory project
		declared  migrator.RevisionTableFormat
		table     string

		dimension      string
		severity       adoptpreflight.Severity
		summary        string
		detail         string
		ready, refused bool
		actions        int
	}{
		{
			name: "a finished native history", layout: native, from: both, record: migrated, directory: both, declared: native,
			dimension: adoptpreflight.DimensionRepresentation, severity: ok,
			summary: "the history is in Ptah's native layout, in schema_migrations", ready: true,
		},
		{
			name: "a finished Atlas history the project names", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			dimension: adoptpreflight.DimensionRepresentation, severity: ok,
			summary: "the project reads the Atlas-compatible history in atlas_schema_revisions", detail: "keep migration.revision_format set to atlas", ready: true,
		},
		{
			name: "an Atlas history the project does not name", layout: atlas, from: both, record: migrated, directory: both,
			dimension: adoptpreflight.DimensionRepresentation, severity: action,
			summary: "the history is in the Atlas-compatible layout, in atlas_schema_revisions", detail: "applies every recorded migration again", actions: 1,
		},
		{
			name: "no history", layout: native, from: both, record: unwritten, directory: both,
			dimension: adoptpreflight.DimensionRepresentation, severity: ok,
			summary: "this database records no migration history", ready: true,
		},
		{
			name: "no history where the project looks", layout: atlas, from: both, record: migrated, directory: both, declared: native,
			dimension: adoptpreflight.DimensionRepresentation, severity: ok,
			summary: "this database records no migration history in schema_migrations", ready: true,
		},
		{
			name: "a table name without a format", layout: native, from: both, record: migrated, directory: both, table: "schema_migrations",
			dimension: adoptpreflight.DimensionRepresentation, severity: refuse,
			summary: `the project names revision table "schema_migrations" and no format for it`, detail: "set the migration revision format", refused: true, actions: 1,
		},
		{
			name: "two histories", layout: atlas, from: both, record: migrated, statements: []string{baseColumns}, directory: both,
			dimension: adoptpreflight.DimensionRepresentation, severity: refuse,
			summary: "this database holds two migration histories", detail: "schema_migrations and atlas_schema_revisions both exist", refused: true, actions: 1,
		},
		{
			name: "a table with the base columns only", layout: native, from: both, record: unwritten, statements: []string{baseColumns}, directory: both, declared: native,
			dimension: adoptpreflight.DimensionRepresentation, severity: action,
			summary: "schema_migrations carries only the base columns", detail: "ALTER TABLE", actions: 2,
		},
		{
			name: "no checksum column", layout: native, from: both, record: unwritten, statements: []string{baseColumns}, directory: both, declared: native,
			dimension: adoptpreflight.DimensionChecksum, severity: action,
			summary: "the recorded revisions carry no checksums to verify", detail: "no checksum column", actions: 2,
		},
		{
			name: "a dirty revision", layout: native, from: both, record: migrated, directory: both, declared: native,
			statements: []string{"UPDATE schema_migrations SET state = 'pending' WHERE version = 2"},
			dimension:  adoptpreflight.DimensionState, severity: refuse,
			summary: "1 revision(s) did not finish", detail: "2 (dirty)", refused: true, actions: 1,
		},
		{
			name: "a failed revision", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			statements: []string{"UPDATE atlas_schema_revisions SET error = 'disk full' || char(10) || 'second line' WHERE version = '2'"},
			dimension:  adoptpreflight.DimensionState, severity: refuse,
			summary: "1 revision(s) did not finish", detail: "run this preflight again: 2 (failed: disk full)", refused: true, actions: 1,
		},
		{
			name: "a partly applied revision", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			statements: []string{"UPDATE atlas_schema_revisions SET applied = 1 WHERE version = '2'"},
			dimension:  adoptpreflight.DimensionState, severity: refuse,
			summary: "1 revision(s) did not finish", detail: "2 (1 of 2 statements applied)", refused: true, actions: 1,
		},
		{
			name: "a revision a rollback left", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			statements: []string{"UPDATE atlas_schema_revisions SET operator_version = '" + revisiontable.DownOperatorVersion + "' WHERE version = '2'"},
			dimension:  adoptpreflight.DimensionState, severity: refuse,
			summary: "1 revision(s) did not finish", detail: "2 (left behind by a rollback)", refused: true, actions: 1,
		},
		{
			name: "no migration directory", layout: native, from: both, record: migrated, declared: native,
			dimension: adoptpreflight.DimensionIdentity, severity: action,
			summary: "the project names no migration directory", detail: "point the project at its migration directory", actions: 2,
		},
		{
			name: "checksums without a migration directory", layout: native, from: both, record: migrated, declared: native,
			dimension: adoptpreflight.DimensionChecksum, severity: action,
			summary: "the recorded checksums were compared with nothing", detail: "no migration directory", actions: 2,
		},
		{
			name: "a migration the directory lacks", layout: native, from: both, record: migrated, directory: pairs("1"), declared: native,
			dimension: adoptpreflight.DimensionIdentity, severity: refuse,
			summary: "1 recorded revision(s) name migrations this directory does not contain", detail: "cannot read the SQL for: 2", refused: true, actions: 2,
		},
		{
			name: "the checksum of a migration the directory lacks", layout: native, from: both, record: migrated, directory: pairs("1"), declared: native,
			dimension: adoptpreflight.DimensionChecksum, severity: refuse,
			summary: "revision 2 names a migration this directory does not hold", detail: "no file to compare", refused: true, actions: 2,
		},
		{
			name: "a migration below the newest applied one", layout: native, from: pairs("1", "3"), record: migrated, directory: pairs("1", "2", "3"), declared: native,
			dimension: adoptpreflight.DimensionIdentity, severity: action,
			summary: "1 migration(s) sit before the applied high-water mark and have not run", detail: "declare the order that admits them", actions: 1,
		},
		{
			name: "an edited migration", layout: native, from: both, record: migrated, directory: both, declared: native,
			statements: []string{"UPDATE schema_migrations SET checksum = 'edited' WHERE version = 1"},
			dimension:  adoptpreflight.DimensionChecksum, severity: refuse,
			summary: "revision 1 records a checksum this directory does not produce", detail: "will not record either as true", refused: true, actions: 1,
		},
		{
			name: "checksums of an earlier directory", layout: atlas, from: atlasFiles(c, "1", "3"), record: migrated, directory: atlasFiles(c, "1", "2", "3"), declared: atlas,
			dimension: adoptpreflight.DimensionChecksum, severity: ok,
			summary: "the recorded checksums verify against an applied-history projection", detail: "the first native write reconciles them", actions: 1,
		},
		{
			name: "a baseline", layout: atlas, from: both, record: baselined, directory: both, declared: atlas,
			dimension: adoptpreflight.DimensionSemantics, severity: action,
			summary: "1 revision(s) are recorded as applied without having run here", detail: "2 (baseline)", actions: 1,
		},
		{
			name: "a revision set by hand", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			statements: []string{"UPDATE atlas_schema_revisions SET type = 4 WHERE version = '1'"},
			dimension:  adoptpreflight.DimensionSemantics, severity: action,
			summary: "1 revision(s) are recorded as applied without having run here", detail: "1 (manually set)", actions: 1,
		},
		{
			name: "rows of another tool", layout: atlas, from: both, record: migrated, directory: both, declared: atlas,
			statements: []string{"UPDATE atlas_schema_revisions SET operator_version = 'Atlas CLI v1.4.0' WHERE version = '1'"},
			dimension:  adoptpreflight.DimensionMetadata, severity: ok,
			summary: "1 of 2 revision(s) were written by another tool", detail: "keep the marker they have", ready: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			report := adopt(c, test.layout, test.from, test.record, test.statements, adoptpreflight.Options{
				MigrationsFS: test.directory.fsys(), DirFormat: test.directory.format,
				RevisionFormat: test.declared, RevisionsTable: test.table,
			})

			found := finding(c, report, test.dimension)
			c.Assert(found.Summary, qt.Contains, test.summary)
			c.Assert(found.Severity, qt.Equals, test.severity)
			c.Assert(found.Detail, qt.Contains, test.detail)
			c.Assert(report.Ready, qt.Equals, test.ready, qt.Commentf("%+v", report.Findings))
			c.Assert(report.Refused, qt.Equals, test.refused, qt.Commentf("%+v", report.Findings))
			c.Assert(report.Actions(), qt.Equals, test.actions, qt.Commentf("%+v", report.Findings))
		})
	}
}

// baseColumns creates the native revision table as the first Ptah release had
// it, with one applied revision.
const baseColumns = `CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, description TEXT NOT NULL, applied_at TIMESTAMP NOT NULL);
INSERT INTO schema_migrations VALUES (1, 'T', '2026-01-01 00:00:00')`
