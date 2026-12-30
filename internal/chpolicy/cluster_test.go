package chpolicy_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chpolicy"
)

func TestDistribute(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"table", "CREATE TABLE `s`.`t` (x String DEFAULT ';') ENGINE = MergeTree ORDER BY x;", "CREATE TABLE `s`.`t` ON CLUSTER '{cluster}' (x String DEFAULT ';') ENGINE = MergeTree ORDER BY x;"},
		{"alter", "ALTER TABLE t ADD COLUMN x UInt8;", "ALTER TABLE t ON CLUSTER '{cluster}' ADD COLUMN x UInt8 SETTINGS alter_sync = 2;"},
		{"drop", "-- drop\nDROP TABLE IF EXISTS t; DROP VIEW v SYNC;", "-- drop\nDROP TABLE IF EXISTS t ON CLUSTER '{cluster}' SYNC; DROP VIEW v ON CLUSTER '{cluster}' SYNC;"},
		{"view", "CREATE OR REPLACE VIEW v (x) AS SELECT ';';", "CREATE OR REPLACE VIEW v (x) ON CLUSTER '{cluster}' AS SELECT ';';"},
		{"materialized", "CREATE MATERIALIZED VIEW v TO t AS SELECT 1;", "CREATE MATERIALIZED VIEW v ON CLUSTER '{cluster}' TO t AS SELECT 1;"},
		{"role", "CREATE ROLE IF NOT EXISTS `reader`;", "CREATE ROLE IF NOT EXISTS `reader` ON CLUSTER '{cluster}';"},
		{"grant", "GRANT SELECT ON db.t TO r;", "GRANT ON CLUSTER '{cluster}' SELECT ON db.t TO r;"},
		{"revoke", "REVOKE r FROM u;", "REVOKE ON CLUSTER '{cluster}' r FROM u;"},
		{"row policy", "CREATE ROW POLICY p ON db.t USING a > 0;", "CREATE ROW POLICY p ON CLUSTER '{cluster}' ON db.t USING a > 0;"},
		{"replicated", "ALTER TABLE `rep`.`t` ADD COLUMN x UInt8;", "ALTER TABLE `rep`.`t` ADD COLUMN x UInt8;"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := chpolicy.WithOptions(t.Context(), chpolicy.Options{Cluster: "{cluster}"})
			chpolicy.RecordDatabase(ctx, "rep", "Replicated", false)
			got, err := chpolicy.Distribute(ctx, tc.in)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, tc.want)
		})
	}
}

func TestDistributeRefusesUnscopedOperation(t *testing.T) {
	c := qt.New(t)
	ctx := chpolicy.WithOptions(t.Context(), chpolicy.Options{Cluster: "prod"})
	_, err := chpolicy.Distribute(ctx, "CREATE RESOURCE foo;")
	c.Assert(err, qt.ErrorMatches, ".*cannot distribute CREATE RESOURCE.*")
	c.Assert(chpolicy.Distributed("SELECT 'ON CLUSTER foo'"), qt.IsFalse)
	c.Assert(chpolicy.Distributed("-- ON CLUSTER foo\nCREATE TABLE t"), qt.IsFalse)
	c.Assert(chpolicy.Distributed("ALTER TABLE t ON CLUSTER foo ADD COLUMN x Int8"), qt.IsTrue)
}
