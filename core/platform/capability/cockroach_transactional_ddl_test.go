package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
)

func TestCockroachTriggerReleases(t *testing.T) {
	for _, row := range []struct {
		version           string
		triggers, replace bool
	}{
		{"23.2.0", false, false}, {"24.2.0", false, false}, {"24.3.0", true, false}, {"25.4.0", true, false}, {"26.2.0", true, true},
	} {
		t.Run(row.version, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ResolveServerVersion("cockroachdb", "CockroachDB CCL v"+row.version).Capabilities
			c.Check(caps.Has(capability.Triggers), qt.Equals, row.triggers)
			c.Check(caps.Has(capability.CreateOrReplaceTrigger), qt.Equals, row.replace)
			c.Check(caps.Has(capability.DropConstraintGeneric), qt.Equals, row.replace)
			c.Check(caps.Has(capability.DropConstraintIfExists), qt.Equals, row.replace)
		})
	}
}

// rollbackRow is one CockroachDB banner and whether a migration wrapped in a
// transaction rolls back as a unit on the server that printed it.
//
// wantRollsBack is not a preference: it is what a rolled-back CREATE TABLE left
// behind when measured through Ptah's own driver against each release.
type rollbackRow struct {
	name          string
	banner        string
	wantRollsBack bool
}

// TestCockroachTransactionalDDLFollowsTheMeasuredReleases pins the boundary
// where CockroachDB stopped rolling schema changes back.
//
// The setting `autocommit_before_ddl` arrived in v24 defaulted off and became
// on in v25, and with it on a schema statement inside a transaction commits
// that transaction before running. The two lines below that boundary keep the
// capability; the ones above it do not (stokaro/ptah#1849).
func TestCockroachTransactionalDDLFollowsTheMeasuredReleases(t *testing.T) {
	rows := []rollbackRow{{
		name:          "v23.2 has no such setting and rolls back",
		banner:        "CockroachDB CCL v23.2.30 (x86_64-pc-linux-gnu)",
		wantRollsBack: true,
	}, {
		name:          "v24.3 has the setting defaulted off and rolls back",
		banner:        "CockroachDB CCL v24.3.20 (x86_64-pc-linux-gnu)",
		wantRollsBack: true,
	}, {
		// The three minors below the measured 25.4 line. They are the reason
		// this arm compares majors: on a minor comparison they fell to
		// CockroachDB23 and kept a rollback none of them does.
		name:          "v25.1 loses the rollback like the rest of its line",
		banner:        "CockroachDB CCL v25.1.10 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}, {
		name:          "v25.2 does too",
		banner:        "CockroachDB CCL v25.2.22 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}, {
		name:          "v25.3 does too",
		banner:        "CockroachDB CCL v25.3.7 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}, {
		name:          "v25.4 is the measured line of that same fact",
		banner:        "CockroachDB CCL v25.4.5 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}, {
		name:          "v26.2 inherits the flipped default",
		banner:        "CockroachDB CCL v26.2.5 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}, {
		name:          "v26.3 inherits it too",
		banner:        "CockroachDB CCL v26.3.0 (x86_64-pc-linux-gnu)",
		wantRollsBack: false,
	}}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			resolved := capability.ResolveServerVersion("cockroachdb", row.banner)
			c.Assert(resolved.Capabilities.Has(capability.TransactionalDDL), qt.Equals, row.wantRollsBack,
				qt.Commentf("banner=%q", row.banner))

			// The scope control. DDLInsideTransaction is a different question
			// -- whether the server takes the statement inside a transaction at
			// all -- and CockroachDB takes it on every line here. Answering the
			// rollback question must not quietly answer this one too.
			c.Assert(resolved.Capabilities.Has(capability.DDLInsideTransaction), qt.IsTrue,
				qt.Commentf("banner=%q", row.banner))
		})
	}
}

// The PostgreSQL wire protocol does not determine whether DDL rolls back.
func TestPostgresWireTargetsHaveTheirOwnTransactionCapability(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		banner  string
		want    bool
	}{{
		name:    "postgresql",
		dialect: "postgres",
		banner:  "PostgreSQL 18.4 on x86_64-pc-linux-gnu",
		want:    true,
	}, {
		name:    "yugabytedb",
		dialect: "yugabytedb",
		banner:  "PostgreSQL 15.2-YB-2026.1.1.0-b0 on x86_64-pc-linux-gnu",
	}}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			resolved := capability.ResolveServerVersion(row.dialect, row.banner)
			c.Assert(resolved.Capabilities.Has(capability.TransactionalDDL), qt.Equals, row.want,
				qt.Commentf("banner=%q", row.banner))
		})
	}
}
