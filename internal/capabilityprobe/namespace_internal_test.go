package capabilityprobe

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

func TestRun_SQLiteAgreesWithItsPreset(t *testing.T) {
	c := qt.New(t)
	report, err := Run(t.Context(), "sqlite://:memory:")
	c.Assert(err, qt.IsNil)
	c.Assert(report.Matched, qt.IsTrue)
	c.Assert(report.Cell.Line, qt.Equals, "3")
	c.Assert(report.Err(), qt.IsNil)
}

func sqliteProbeSession(t *testing.T) *session {
	t.Helper()
	conn, err := dbschema.ConnectToDatabase(t.Context(), "sqlite://:memory:")
	qt.New(t).Assert(err, qt.IsNil)
	t.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return &session{conn: conn, dialect: platform.SQLite, namespace: "probe_owner"}
}

func TestConfirmNamespace_CountsUserNamesWithSQLitePrefix(t *testing.T) {
	c := qt.New(t)
	s := sqliteProbeSession(t)
	_, err := s.confirmNamespace(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(s.exec(t.Context(), "CREATE TABLE sqlitedata (n INTEGER PRIMARY KEY AUTOINCREMENT)").Accepted, qt.IsTrue)
	_, err = s.confirmNamespace(t.Context())
	c.Assert(err, qt.ErrorMatches, ".*already holds 1 table.*")
}

func TestEnterNamespace_CleansUpOnlyWhatItOwns(t *testing.T) {
	c := qt.New(t)
	s := sqliteProbeSession(t)
	ctx := t.Context()
	const create = "CREATE TABLE probe_owner (n INTEGER)"
	const drop = "DROP TABLE probe_owner"
	err := s.enterNamespace(ctx, []string{create, "INVALID"}, drop)
	c.Assert(err, qt.ErrorMatches, ".*probe_owner.*")
	c.Assert(s.exec(ctx, create).Accepted, qt.IsTrue)
	c.Assert(s.enterNamespace(ctx, []string{create}, drop), qt.IsNotNil)
	c.Assert(s.exec(ctx, drop).Accepted, qt.IsTrue)
	err = s.enterNamespace(ctx, []string{create, "INVALID"}, "DROP TABLE nonexistent")
	c.Assert(err, qt.ErrorMatches, ".*probe_owner.*cleanup failed.*nonexistent.*")
}

func TestWriteReport_ShowsCleanupRefusals(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder
	WriteReport(&out, &Report{Cleanup: []Attempt{{Statement: "DROP ROLE spare", Accepted: true}, {Statement: "DROP USER probe_owner", ServerErr: "permission denied"}}})
	c.Assert(out.String(), qt.Contains, "Cleanup failed: REFUSED   DROP USER probe_owner  -> permission denied")
	c.Assert(out.String(), qt.Not(qt.Contains), "DROP ROLE spare")
}
