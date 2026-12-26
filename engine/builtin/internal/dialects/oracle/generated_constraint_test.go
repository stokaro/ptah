package oracle_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
)

// checkLookup is the block that drops the CHECK z IN ('a', 'b') of table T1,
// whose name the server chose and which is not deferrable, from the session's
// current schema.
const checkLookup = `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
    AND c.table_name = 'T1'
    AND c.constraint_type = 'C'
    AND c.generated = 'GENERATED NAME'
    AND REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = 'z IN (''a'', ''b'')'
    AND c.deferrable = 'NOT DEFERRABLE';
  EXECUTE IMMEDIATE 'ALTER TABLE T1 DROP CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has no NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b'')');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has more than one NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b''); drop the one to remove by its name');
END;
`

// deferredCheckLookup is the block that drops the CHECK n < 100 of table DK,
// whose name the server chose and which is deferrable and initially deferred.
// A plan that makes it not deferrable adds the new CHECK, which holds the same
// condition, before this block runs.
const deferredCheckLookup = `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
    AND c.table_name = 'DK'
    AND c.constraint_type = 'C'
    AND c.generated = 'GENERATED NAME'
    AND REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = 'n < 100'
    AND c.deferrable = 'DEFERRABLE' AND c.deferred = 'DEFERRED';
  EXECUTE IMMEDIATE 'ALTER TABLE dk DROP CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table dk has no DEFERRABLE INITIALLY DEFERRED CHECK constraint with a server-generated name and the condition n < 100');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table dk has more than one DEFERRABLE INITIALLY DEFERRED CHECK constraint with a server-generated name and the condition n < 100; drop the one to remove by its name');
END;
`

// foreignKeyLookup is the block that drops the foreign key over A and "b" of
// table app."T3", whose name the server chose, from schema APP.
const foreignKeyLookup = `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = 'APP'
    AND c.table_name = 'T3'
    AND c.constraint_type = 'R'
    AND c.generated = 'GENERATED NAME'
    AND (SELECT LISTAGG('"' || cc.column_name || '"', ',') WITHIN GROUP (ORDER BY cc.position) FROM all_cons_columns cc WHERE cc.owner = c.owner AND cc.constraint_name = c.constraint_name) = '"A","b"';
  EXECUTE IMMEDIATE 'ALTER TABLE app.T3 DROP CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table app.T3 has no FOREIGN KEY constraint with a server-generated name on the columns A, "b"');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table app.T3 has more than one FOREIGN KEY constraint with a server-generated name on the columns A, "b"; drop the one to remove by its name');
END;
`

// checkValidateLookup is the block that validates the CHECK of checkLookup.
// It finds only a constraint that is disabled or not validated, so a twin of
// the same condition the server already enforces is not a second match and
// the block does not fail with TOO_MANY_ROWS.
const checkValidateLookup = `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
    AND c.table_name = 'T1'
    AND c.constraint_type = 'C'
    AND c.generated = 'GENERATED NAME'
    AND REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = 'z IN (''a'', ''b'')'
    AND c.deferrable = 'NOT DEFERRABLE'
    AND (c.status = 'DISABLED' OR c.validated = 'NOT VALIDATED');
  EXECUTE IMMEDIATE 'ALTER TABLE T1 ENABLE VALIDATE CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has no NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b'') that is disabled or not validated');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has more than one NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b'') that is disabled or not validated; validate the one to enable by its name');
END;
`

// foreignKeyValidateLookup is the block that validates the foreign key of
// foreignKeyLookup, found in the same state as checkValidateLookup finds its
// CHECK.
const foreignKeyValidateLookup = `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = 'APP'
    AND c.table_name = 'T3'
    AND c.constraint_type = 'R'
    AND c.generated = 'GENERATED NAME'
    AND (SELECT LISTAGG('"' || cc.column_name || '"', ',') WITHIN GROUP (ORDER BY cc.position) FROM all_cons_columns cc WHERE cc.owner = c.owner AND cc.constraint_name = c.constraint_name) = '"A","b"'
    AND (c.status = 'DISABLED' OR c.validated = 'NOT VALIDATED');
  EXECUTE IMMEDIATE 'ALTER TABLE app.T3 ENABLE VALIDATE CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table app.T3 has no FOREIGN KEY constraint with a server-generated name on the columns A, "b" that is disabled or not validated');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table app.T3 has more than one FOREIGN KEY constraint with a server-generated name on the columns A, "b" that is disabled or not validated; validate the one to enable by its name');
END;
`

// TestDropConstraint_FindsAGeneratedNameByDefinition renders the removal of a
// constraint whose name the server chose. Oracle takes that name from a
// counter of the whole database, so another account holding the same
// constraint has another name for it, and a drop by the name read fails there
// with ORA-02443 (stokaro/ptah#6764). A key is dropped by its definition, and
// a CHECK or a foreign key by a block that finds it by its condition or its
// columns. A CHECK is found by its deferral too, since a replacement that
// changes only the deferral is added first and holds the same condition.
// Measured on Oracle 23.26.3: each statement drops the constraint in an
// account other than the one the name was read from, and the block raises
// ORA-20001 where two constraints match.
func TestDropConstraint_FindsAGeneratedNameByDefinition(t *testing.T) {
	tests := []struct {
		name      string
		table     string
		operation *ast.DropConstraintOperation
		want      string
	}{
		{
			name:      "a primary key",
			table:     "T1",
			operation: &ast.DropConstraintOperation{ConstraintName: "SYS_C008874", PrimaryKey: true, GeneratedName: true, Columns: []string{"ID"}},
			want:      "ALTER TABLE T1 DROP PRIMARY KEY;\n",
		},
		{
			name:      "a unique key over two columns",
			table:     "T1",
			operation: &ast.DropConstraintOperation{ConstraintName: "SYS_C008876", Unique: true, GeneratedName: true, Columns: []string{"A", "B"}},
			want:      "ALTER TABLE T1 DROP UNIQUE (A, B);\n",
		},
		{
			name:  "a CHECK, with the spaces around its condition",
			table: "T1",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "SYS_C008901", GeneratedName: true, CheckExpression: " z IN ('a', 'b') ",
			},
			want: checkLookup,
		},
		{
			name:  "a deferred CHECK, beside a replacement that changes only its deferral",
			table: "dk",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "SYS_C008903", GeneratedName: true, CheckExpression: "n < 100", Deferrable: true, Initially: "deferred",
			},
			want: deferredCheckLookup,
		},
		{
			name:  "a foreign key of a table in another schema",
			table: `app."T3"`,
			operation: &ast.DropConstraintOperation{
				ConstraintName: "SYS_C008902", ForeignKey: true, GeneratedName: true, Columns: []string{"A", `"b"`},
			},
			want: foreignKeyLookup,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.AlterTableNode{Name: test.table, Operations: []ast.AlterOperation{test.operation}}

			rendered := render(c, capability.Oracle23(), node)

			c.Assert(rendered, qt.Equals, test.want)
		})
	}
}

// TestDropConstraint_NamesAConstraintItCannotFind renders by its name a
// removal that says too little to find the constraint otherwise, and every
// constraint whose name a declaration chose.
func TestDropConstraint_NamesAConstraintItCannotFind(t *testing.T) {
	tests := []struct {
		name      string
		operation *ast.DropConstraintOperation
		want      string
	}{
		{
			name:      "a generated unique key whose columns are unknown",
			operation: &ast.DropConstraintOperation{ConstraintName: "SYS_C1", Unique: true, GeneratedName: true},
			want:      "ALTER TABLE t DROP CONSTRAINT SYS_C1;\n",
		},
		{
			name:      "a generated CHECK whose condition is unknown",
			operation: &ast.DropConstraintOperation{ConstraintName: "SYS_C2", GeneratedName: true},
			want:      "ALTER TABLE t DROP CONSTRAINT SYS_C2;\n",
		},
		{
			name:      "a CHECK a declaration named",
			operation: &ast.DropConstraintOperation{ConstraintName: "ck_t", CheckExpression: "v > 0"},
			want:      "ALTER TABLE t DROP CONSTRAINT ck_t;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{test.operation}}

			rendered := render(c, capability.Oracle23(), node)

			c.Assert(rendered, qt.Equals, test.want)
		})
	}
}

// TestDropConstraint_FindsATwinByItsState renders the removal of one of two
// server-named CHECKs with the same condition. The condition alone finds
// both, so the block finds the one in the state the database held it in.
func TestDropConstraint_FindsATwinByItsState(t *testing.T) {
	c := qt.New(t)
	node := &ast.AlterTableNode{Name: "T1", Operations: []ast.AlterOperation{&ast.DropConstraintOperation{
		ConstraintName: "SYS_C1", GeneratedName: true, CheckExpression: "z IN ('a', 'b')",
		TwinState: true, Disabled: true, NotValid: true,
	}}}

	rendered := render(c, capability.Oracle23(), node)

	c.Assert(rendered, qt.Equals, `DECLARE
  generated_name VARCHAR2(128);
BEGIN
  SELECT c.constraint_name INTO generated_name
  FROM all_constraints c
  WHERE c.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
    AND c.table_name = 'T1'
    AND c.constraint_type = 'C'
    AND c.generated = 'GENERATED NAME'
    AND REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = 'z IN (''a'', ''b'')'
    AND c.deferrable = 'NOT DEFERRABLE'
    AND c.status = 'DISABLED' AND c.validated = 'NOT VALIDATED';
  EXECUTE IMMEDIATE 'ALTER TABLE T1 DROP CONSTRAINT "' || generated_name || '"';
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has no NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b'') that is disabled and not validated');
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'table T1 has more than one NOT DEFERRABLE CHECK constraint with a server-generated name and the condition z IN (''a'', ''b'') that is disabled and not validated; drop the one to remove by its name');
END;
`)
}

// TestValidateConstraint_FindsAGeneratedNameByDefinition renders the
// validation of a disabled or unvalidated constraint whose name the server
// chose. Named by that name, the statement fails with ORA-02443 in any other
// account; found by its condition and deferral, or by its columns, it
// validates the constraint the account holds.
func TestValidateConstraint_FindsAGeneratedNameByDefinition(t *testing.T) {
	tests := []struct {
		name      string
		table     string
		operation *ast.ValidateConstraintOperation
		want      string
	}{
		{
			name:  "a CHECK",
			table: "T1",
			operation: &ast.ValidateConstraintOperation{
				ConstraintName: "SYS_C008933", GeneratedName: true, CheckExpression: "z IN ('a', 'b')",
			},
			want: checkValidateLookup,
		},
		{
			name:  "a foreign key of a table in another schema",
			table: `app."T3"`,
			operation: &ast.ValidateConstraintOperation{
				ConstraintName: "SYS_C008934", ForeignKey: true, GeneratedName: true, Columns: []string{"A", `"b"`},
			},
			want: foreignKeyValidateLookup,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.AlterTableNode{Name: test.table, Operations: []ast.AlterOperation{test.operation}}

			rendered := render(c, capability.Oracle23(), node)

			c.Assert(rendered, qt.Equals, test.want)
		})
	}
}

// TestValidateConstraint_NamesAConstraintItCannotFind validates by its name a
// constraint a declaration named, and a generated one whose definition is
// unknown.
func TestValidateConstraint_NamesAConstraintItCannotFind(t *testing.T) {
	tests := []struct {
		name      string
		operation *ast.ValidateConstraintOperation
		want      string
	}{
		{
			name:      "a generated CHECK whose condition is unknown",
			operation: &ast.ValidateConstraintOperation{ConstraintName: "SYS_C2", GeneratedName: true},
			want:      "ALTER TABLE t ENABLE VALIDATE CONSTRAINT SYS_C2;\n",
		},
		{
			name:      "a CHECK a declaration named",
			operation: &ast.ValidateConstraintOperation{ConstraintName: "ck_t", CheckExpression: "v > 0"},
			want:      "ALTER TABLE t ENABLE VALIDATE CONSTRAINT ck_t;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{test.operation}}

			rendered := render(c, capability.Oracle23(), node)

			c.Assert(rendered, qt.Equals, test.want)
		})
	}
}

// TestDropConstraint_ComparesALongConditionInPLSQL finds a CHECK whose
// condition is longer than the 4000 bytes ALL_CONSTRAINTS keeps in a VARCHAR2
// column and a SQL literal holds. The block compares the whole condition with
// the LONG column, and raises what the lookup of a short one raises.
func TestDropConstraint_ComparesALongConditionInPLSQL(t *testing.T) {
	c := qt.New(t)
	condition := "a IN (" + strings.Repeat("'x', ", 1000) + "'y')"

	sql, err := builtin.RenderSQL("oracle", &ast.AlterTableNode{Name: "T1", Operations: []ast.AlterOperation{
		&ast.DropConstraintOperation{ConstraintName: "SYS_C1", GeneratedName: true, CheckExpression: condition},
	}})

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Not(qt.Contains), "search_condition_vc")
	c.Assert(sql, qt.Contains, "  FOR held IN (SELECT c.constraint_name, c.search_condition\n  FROM all_constraints c\n")
	c.Assert(sql, qt.Contains, "AND c.deferrable = 'NOT DEFERRABLE') LOOP\n")
	c.Assert(sql, qt.Contains, "= '"+strings.ReplaceAll(condition, "'", "''")+"' THEN\n")
	c.Assert(sql, qt.Contains, "        RAISE TOO_MANY_ROWS;\n")
	c.Assert(sql, qt.Contains, "    RAISE NO_DATA_FOUND;\n")
}
