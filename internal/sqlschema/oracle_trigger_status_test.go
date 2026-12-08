package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

// oracleStatusTriggers declares a table and two triggers on it, one created
// disabled, one of them with a case-sensitive name.
const oracleStatusTriggers = "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(100));\n" +
	"CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW\nBEGIN\n  :NEW.note := 'new';\nEND;\n/\n" +
	"CREATE TRIGGER \"orders_ad\" AFTER DELETE ON orders FOR EACH ROW DISABLE\nBEGIN\n  NULL;\nEND;\n/\n"

// triggerStatuses reads sql as an Oracle schema file and returns each trigger's
// name, as the read spells it, and whether it is disabled.
func triggerStatuses(c *qt.C, sql string) map[string]bool {
	c.Helper()
	database, _, err := sqlschema.Read([]byte(sql), platform.Oracle)
	c.Assert(err, qt.IsNil)
	statuses := make(map[string]bool, len(database.Triggers))
	for _, trigger := range database.Triggers {
		statuses[trigger.Name] = trigger.Disabled
	}
	return statuses
}

// TestRead_OracleAlterTriggerStatus_HappyPath applies ALTER TRIGGER ENABLE and
// DISABLE to the trigger declared before it, the names compared as Oracle
// stores them, so a migration the plan writes for a status change reads back
// over the declaration it changes. The statement is the one the Oracle
// renderer writes for a status-only node.
func TestRead_OracleAlterTriggerStatus_HappyPath(t *testing.T) {
	c := qt.New(t)
	disable, err := builtin.RenderSQL(platform.Oracle, ast.NewCreateTrigger("orders_bi", "orders").SetDisabled(true).SetStatusOnly())
	c.Assert(err, qt.IsNil)
	tests := []struct {
		name string
		sql  string
		want map[string]bool
	}{
		{
			name: "the declaration alone",
			sql:  oracleStatusTriggers,
			want: map[string]bool{"orders_bi": false, `"orders_ad"`: true},
		},
		{
			name: "the statement a plan writes to disable a trigger",
			sql:  oracleStatusTriggers + disable,
			want: map[string]bool{"orders_bi": true, `"orders_ad"`: true},
		},
		{
			name: "an upper-case name and a case-sensitive one",
			sql:  oracleStatusTriggers + "ALTER TRIGGER ORDERS_BI DISABLE;\nALTER TRIGGER \"orders_ad\" ENABLE;\n",
			want: map[string]bool{"orders_bi": true, `"orders_ad"`: false},
		},
		{
			name: "the last status written",
			sql:  oracleStatusTriggers + "ALTER TRIGGER orders_bi DISABLE;\nALTER TRIGGER orders_bi ENABLE;\n",
			want: map[string]bool{"orders_bi": false, `"orders_ad"`: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statuses := triggerStatuses(c, test.sql)

			c.Assert(statuses, qt.DeepEquals, test.want)
		})
	}
}

// TestRead_OracleAlterTriggerStatus_FailurePath refuses an ALTER TRIGGER whose
// name matches no declared trigger as Oracle stores it, and every clause other
// than ENABLE and DISABLE, by name. Elsewhere ALTER TRIGGER stays refused.
func TestRead_OracleAlterTriggerStatus_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "a name no trigger has",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER orders_missing DISABLE;\n",
			wantErr: `(?s).*ALTER TRIGGER orders_missing: no trigger of that name is declared before it.*`,
		},
		{
			name:    "a bare name folded to one no trigger has",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER orders_ad ENABLE;\n",
			wantErr: `(?s).*ALTER TRIGGER orders_ad: no trigger of that name is declared before it.*`,
		},
		{
			name:    "a status before the trigger",
			dialect: platform.Oracle,
			sql:     "ALTER TRIGGER orders_bi DISABLE;\n" + oracleStatusTriggers,
			wantErr: `(?s).*ALTER TRIGGER orders_bi: no trigger of that name is declared before it.*`,
		},
		{
			name:    "COMPILE",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER orders_bi COMPILE;\n",
			wantErr: `(?s).*ALTER TRIGGER orders_bi COMPILE; Ptah reads ALTER TRIGGER ENABLE and DISABLE.*`,
		},
		{
			name:    "RENAME TO",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER orders_bi RENAME TO orders_bi2;\n",
			wantErr: `(?s).*ALTER TRIGGER orders_bi RENAME; Ptah reads ALTER TRIGGER ENABLE and DISABLE.*`,
		},
		{
			name:    "EDITIONABLE",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER orders_bi EDITIONABLE;\n",
			wantErr: `(?s).*ALTER TRIGGER orders_bi EDITIONABLE; Ptah reads ALTER TRIGGER ENABLE and DISABLE.*`,
		},
		{
			name:    "a schema on the name",
			dialect: platform.Oracle,
			sql:     oracleStatusTriggers + "ALTER TRIGGER app.orders_bi DISABLE;\n",
			wantErr: `(?s).*ALTER TRIGGER app\.orders_bi names a schema, and a trigger is in its table's schema; write the trigger's name alone.*`,
		},
		{
			name:    "PostgreSQL",
			dialect: platform.Postgres,
			sql:     "ALTER TRIGGER t ON x RENAME TO u;\n",
			wantErr: `(?s).*unsupported ALTER target: TRIGGER.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}
