package capabilityprobe

// White-box testing required: dropRoleStatements is what the probe's cleanup
// sends to remove a role it created, and the package reaches it only from a
// run against a live server, where a statement the engine lacks shows up as a
// refusal in the report rather than as a failed test.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// Each engine gets the role drop it has, as its descriptor states: DROP OWNED
// BY only where the engine has it, and IF EXISTS only where DROP ROLE takes
// it. ClickHouse 24.10 and 26.11, MySQL 8.4, MariaDB 11.8 and SQL Server 2025
// refuse DROP OWNED BY, so the PostgreSQL pair would leave a refusal in every
// report there; Oracle refuses both.
func TestDropRoleStatements(t *testing.T) {
	tests := []struct {
		dialect string
		want    []string
	}{
		{dialect: platform.Postgres, want: []string{"DROP OWNED BY r", "DROP ROLE IF EXISTS r"}},
		{dialect: platform.CockroachDB, want: []string{"DROP OWNED BY r", "DROP ROLE IF EXISTS r"}},
		{dialect: platform.YugabyteDB, want: []string{"DROP OWNED BY r", "DROP ROLE IF EXISTS r"}},
		{dialect: platform.ClickHouse, want: []string{"DROP ROLE IF EXISTS r"}},
		{dialect: platform.MySQL, want: []string{"DROP ROLE IF EXISTS r"}},
		{dialect: platform.MariaDB, want: []string{"DROP ROLE IF EXISTS r"}},
		{dialect: platform.SQLServer, want: []string{"DROP ROLE IF EXISTS r"}},
		{dialect: platform.Oracle, want: []string{"DROP ROLE r"}},
	}

	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			got := dropRoleStatements(test.dialect, "r")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
