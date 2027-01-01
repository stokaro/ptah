package oracle

// White-box testing required: Oracle catalog normalization is a package-local
// correctness primitive with no direct exported API.

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
)

func number(value int64) sql.NullInt64 { return sql.NullInt64{Int64: value, Valid: true} }

// TestFormatColumnType_ComposesTheDeclaredSpelling holds the property that made
// a live schema fail to match itself.
//
// DATA_TYPE alone is not the type: a VARCHAR2(200) and a VARCHAR2(4000) both
// report VARCHAR2, and a NUMBER(10) and a bare NUMBER both report NUMBER, so
// reading only that column answered `type = NUMBER` for every integer column.
func TestFormatColumnType_ComposesTheDeclaredSpelling(t *testing.T) {
	tests := []struct {
		name       string
		dataType   string
		vectorInfo sql.NullString
		charLength sql.NullInt64
		charUsed   string
		precision  sql.NullInt64
		scale      sql.NullInt64
		want       string
	}{
		{name: "integer", dataType: "NUMBER", precision: number(10), scale: number(0), want: "NUMBER(10)"},
		{name: "boolean width", dataType: "NUMBER", precision: number(1), scale: number(0), want: "NUMBER(1)"},
		{name: "decimal keeps its scale", dataType: "NUMBER", precision: number(5), scale: number(2), want: "NUMBER(5,2)"},
		// An unconstrained NUMBER reports a NULL precision and a NULL scale,
		// measured on 23.26 -- not a zero, which is what a plain int64 scan
		// would have recorded.
		{name: "unconstrained number", dataType: "NUMBER", want: "NUMBER"},
		// A column declared INTEGER or NUMBER(*,0) reports a NULL precision and a scale
		// of 0, measured on 23.26. It holds no fraction, so it is no bare NUMBER, and a
		// declared NUMBER over it is a change.
		{name: "no precision and a scale", dataType: "NUMBER", scale: number(0), want: "NUMBER(*,0)"},
		{name: "no precision and a real scale", dataType: "NUMBER", scale: number(2), want: "NUMBER(*,2)"},
		{name: "varchar2", dataType: "VARCHAR2", charLength: number(200), want: "VARCHAR2(200)"},
		{name: "varchar2 character length", dataType: "VARCHAR2", charLength: number(100), charUsed: "C", want: "VARCHAR2(100 CHAR)"},
		{name: "char", dataType: "CHAR", charLength: number(3), want: "CHAR(3)"},
		{name: "char character length", dataType: "CHAR", charLength: number(3), charUsed: "C", want: "CHAR(3 CHAR)"},
		{name: "raw", dataType: "RAW", charLength: number(16), want: "RAW(16)"},
		{name: "clob carries no width", dataType: "CLOB", want: "CLOB"},
		{name: "json carries no width", dataType: "JSON", want: "JSON"},
		// A column declared TIMESTAMP reports DATA_TYPE `TIMESTAMP(6)` with
		// DATA_SCALE 6. Appending the scale again would write TIMESTAMP(6)(6).
		{name: "timestamp already carries its precision", dataType: "TIMESTAMP(6)", scale: number(6), want: "TIMESTAMP(6)"},
		{name: "interval already carries its precision", dataType: "INTERVAL DAY(2) TO SECOND(6)", precision: number(2), scale: number(6), want: "INTERVAL DAY(2) TO SECOND(6)"},
		// VECTOR_INFO carries the completed form, so the column reads back as
		// the declaration folds: measured on 23.26.3.0.0, a column declared
		// VECTOR(1536, FLOAT32) reports VECTOR(1536,FLOAT32,DENSE).
		{name: "vector carries its dimension and format", dataType: "VECTOR", vectorInfo: text("VECTOR(1536,FLOAT32,DENSE)"), want: "VECTOR(1536,FLOAT32,DENSE)"},
		{name: "vector left unspecified", dataType: "VECTOR", vectorInfo: text("VECTOR(*,*,DENSE)"), want: "VECTOR(*,*,DENSE)"},
		{name: "sparse vector", dataType: "VECTOR", vectorInfo: text("VECTOR(1000,INT8,SPARSE)"), want: "VECTOR(1000,INT8,SPARSE)"},
		// A catalog without the column projects NULL, which is every line the
		// capability turns the projection off for. The bare name is all there
		// is to report, and inventing a shape would describe a column the
		// server never answered for.
		{name: "vector where the catalog cannot describe it", dataType: "VECTOR", want: "VECTOR"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := formatColumnType(test.dataType, test.vectorInfo, test.charLength, test.precision, test.scale, test.charUsed)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestAssignDefault_SeparatesOraclesOwnBookkeeping pins the three values
// DATA_DEFAULT can hold.
//
// Reading it as a user default made a schema Ptah had just applied read back
// wrong twice over: a virtual column reported its expression as a DEFAULT and
// nothing saying it was generated, and an identity column reported the nextval
// of the sequence Oracle created for it -- a name that differs in every
// database, so no two catalogs would ever compare equal.
func TestAssignDefault_SeparatesOraclesOwnBookkeeping(t *testing.T) {
	tests := []struct {
		name          string
		identity      bool
		virtual       bool
		value         sql.NullString
		wantDefault   string
		wantGenerated string
		wantKind      string
	}{
		{
			name:        "a declared default",
			value:       sql.NullString{String: "0", Valid: true},
			wantDefault: "0",
		},
		{
			name:        "a default copied from a domain",
			value:       sql.NullString{String: "'x''y'\x00\x00\x00\x00\x00\x00", Valid: true},
			wantDefault: "'x''y'",
		},
		{
			name:          "a virtual column's expression",
			virtual:       true,
			value:         sql.NullString{String: `"size"*2`, Valid: true},
			wantGenerated: `"size"*2`,
			wantKind:      "VIRTUAL",
		},
		{
			name:     "an identity column's sequence",
			identity: true,
			value:    sql.NullString{String: `"PTAH"."ISEQ$$_73294".nextval`, Valid: true},
		},
		{
			name:  "no default at all",
			value: sql.NullString{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			var column catalog.Column
			assignDefault(&column, test.identity, test.virtual, test.value)

			c.Assert(stringValue(column.ColumnDefault), qt.Equals, test.wantDefault)
			c.Assert(stringValue(column.GeneratedExpression), qt.Equals, test.wantGenerated)
			c.Assert(column.GeneratedKind, qt.Equals, test.wantKind)
		})
	}
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// TestNumberPointer_AnswersNilForWhatThisModelCannotHold pins the value that
// ended the first live read of an Oracle schema.
//
// A sequence created with no MAXVALUE gets Oracle's default of 10^28 - 1, and
// ALL_SEQUENCES reports it in full. Scanning that into an int64 failed with
// `value out of range`; answering nil says this model carries no bound there,
// which is true, where a clamped number would be a bound nobody declared.
func TestNumberPointer_AnswersNilForWhatThisModelCannotHold(t *testing.T) {
	var (
		one      = int64(1)
		minInt64 = int64(-9223372036854775808)
		twenty   = int64(20)
	)

	tests := []struct {
		name  string
		value sql.NullString
		want  *int64
	}{
		{name: "a plain increment", value: sql.NullString{String: "1", Valid: true}, want: &one},
		{name: "a negative bound", value: sql.NullString{String: "-9223372036854775808", Valid: true}, want: &minInt64},
		{name: "Oracle's default MAXVALUE", value: sql.NullString{String: "9999999999999999999999999999", Valid: true}},
		{name: "NULL", value: sql.NullString{}},
		{name: "whitespace around the number", value: sql.NullString{String: "  20  ", Valid: true}, want: &twenty},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := numberPointer(test.value)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestDropStatement_CarriesTheClausesCleanupNeeds holds the two clauses that
// make a repeated cleanup work.
//
// CASCADE CONSTRAINTS means a cycle of foreign keys does not decide the order,
// and PURGE keeps the table out of the recycle bin -- where it would keep its
// storage and be listed by USER_OBJECTS on the next run.
func TestDropStatement_CarriesTheClausesCleanupNeeds(t *testing.T) {
	tests := []struct {
		name string
		kind string
		want string
	}{
		{name: "table", kind: "TABLE", want: `DROP TABLE "ORA_POSTS" CASCADE CONSTRAINTS PURGE`},
		{name: "view", kind: "VIEW", want: `DROP VIEW "ORA_POSTS"`},
		{name: "sequence", kind: "SEQUENCE", want: `DROP SEQUENCE "ORA_POSTS"`},
		{name: "materialized view", kind: "MATERIALIZED VIEW", want: `DROP MATERIALIZED VIEW "ORA_POSTS"`},
		{name: "type", kind: "TYPE", want: `DROP TYPE "ORA_POSTS" FORCE`},
		// No FORCE: with a column still using the domain, FORCE takes the
		// domain off that column rather than failing.
		{name: "domain", kind: "DOMAIN", want: `DROP DOMAIN "ORA_POSTS"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dropStatement(test.kind, "ORA_POSTS"), qt.Equals, test.want)
		})
	}
}

// TestQueriesExcludeTheRecycleBin pins the filters that keep dropped objects out
// of a read.
//
// Oracle does not delete a dropped table: it renames it to BIN$... and keeps it
// until the bin is purged, and all_tables lists it like any other. Measured
// against 23.26 -- after one apply dropped a table, dba_recyclebin held it and
// the next plan answered
//
//	ALTER TABLE APPUSER."BIN$WZaxbiSHASjgYwUAEawI+Q==$0" DROP CONSTRAINT ...
//
// which compounds: every apply that drops a table leaves an entry the next read
// treats as live. all_tables carries the flag; the other catalogs do not, so
// they are filtered by the name Oracle gives a recycled object.
func TestQueriesExcludeTheRecycleBin(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "tables use the catalog flag", query: tableQuery, want: "t.dropped = 'NO'"},
		{name: "columns exclude recycled tables", query: columnQueryTail, want: "c.table_name NOT LIKE 'BIN$%'"},
		{name: "constraints exclude recycled tables", query: constraintQuery, want: "c.table_name NOT LIKE 'BIN$%'"},
		{name: "referenced keys exclude recycled tables", query: referencedKeyQuery, want: "c.table_name NOT LIKE 'BIN$%'"},
		{name: "indexes exclude recycled tables", query: indexQuery, want: "i.table_name NOT LIKE 'BIN$%'"},
		{name: "indexes exclude recycled indexes", query: indexQuery, want: "i.index_name NOT LIKE 'BIN$%'"},
		{name: "indexes exclude the refresh index of a materialized view", query: indexQuery, want: `'I_SNAP$_' || RTRIM(SUBSTRB(mview_name, 1, 116)) AS refresh_index`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(tt.query, qt.Contains, tt.want)
		})
	}
}

// TestWithoutGeneratedKeys_KeepsWhatTheDeclarationCanMatch pins which key
// constraints survive a read.
//
// Oracle names an inline key itself -- `id INTEGER PRIMARY KEY` becomes
// SYS_C008644 -- and the declaration has no name to compare that against, so a
// plan drops it and the next apply recreates it under a fresh number. The fact
// is not lost: markKeyColumns runs first and puts IsPrimaryKey on the column,
// which is the shape the declared side uses.
//
// A constraint the user named arrives as 'USER NAME' and is kept, because that
// one does have a counterpart to compare against.
func TestWithoutGeneratedKeys_KeepsWhatTheDeclarationCanMatch(t *testing.T) {
	tests := []struct {
		name    string
		desired map[string]bool
		want    []string
	}{
		{
			name:    "an inline key Oracle named is dropped",
			desired: map[string]bool{"SYS_C008644": true},
			want:    []string{"orders_total_check", "uq_email", "fk_author"},
		},
		{
			name:    "nothing generated leaves the list alone",
			desired: make(map[string]bool),
			want:    []string{"SYS_C008644", "orders_total_check", "uq_email", "fk_author"},
		},
		{
			name:    "a user-named unique is kept even beside a generated one",
			desired: map[string]bool{"SYS_C008644": true, "SYS_C008700": true},
			want:    []string{"orders_total_check", "uq_email", "fk_author"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			constraints := []catalog.Constraint{
				{Name: "SYS_C008644", Type: "PRIMARY KEY"},
				{Name: "orders_total_check", Type: "CHECK"},
				{Name: "uq_email", Type: "UNIQUE"},
				{Name: "fk_author", Type: "FOREIGN KEY"},
			}

			kept := withoutGeneratedKeys(constraints, tt.desired)

			names := make([]string, 0, len(kept))
			for _, constraint := range kept {
				names = append(names, constraint.Name)
			}
			c.Assert(names, qt.DeepEquals, tt.want)
		})
	}
}

// TestCarriedOnColumns_KeepsADeferrablePrimaryKey leaves a key Oracle named to
// its columns, except a primary key that defers: a column flag has no
// deferral, so read as one the key would compare equal to a plain one.
func TestCarriedOnColumns_KeepsADeferrablePrimaryKey(t *testing.T) {
	tests := []struct {
		name       string
		generated  string
		kind       string
		deferrable string
		want       bool
	}{
		{name: "a primary key Oracle named", generated: "GENERATED NAME", kind: "P", deferrable: "NOT DEFERRABLE", want: true},
		{name: "a UNIQUE Oracle named", generated: "GENERATED NAME", kind: "U", deferrable: "NOT DEFERRABLE", want: true},
		{name: "a deferrable UNIQUE Oracle named", generated: "GENERATED NAME", kind: "U", deferrable: "DEFERRABLE", want: true},
		{name: "a deferrable primary key Oracle named", generated: "GENERATED NAME", kind: "P", deferrable: "DEFERRABLE"},
		{name: "a primary key the user named", generated: "USER NAME", kind: "P", deferrable: "NOT DEFERRABLE"},
		{name: "a CHECK Oracle named", generated: "GENERATED NAME", kind: "C", deferrable: "NOT DEFERRABLE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(carriedOnColumns(tt.generated, tt.kind, tt.deferrable), qt.Equals, tt.want)
		})
	}
}

// text wraps a catalog string that may be absent.
func text(value string) sql.NullString {
	return sql.NullString{String: value, Valid: true}
}

// TestNewConstraint_DeferralAndGeneratedName holds what a constraint row
// reports about its timing and its name. Oracle answers DEFERRED = IMMEDIATE
// for a NOT DEFERRABLE key; carried into the model, the timing is written out
// as DEFERRABLE INITIALLY IMMEDIATE, so it is kept only for a deferrable key.
// GENERATED says whether Oracle chose the name, which lets a comparison pair
// an unnamed declared CHECK with the one Oracle named SYS_C<n>, and STATUS
// whether the server checks rows against the constraint at all.
func TestNewConstraint_DeferralAndGeneratedName(t *testing.T) {
	tests := []struct {
		name          string
		row           constraintRow
		deferrable    bool
		initially     string
		generatedName bool
		disabled      bool
	}{
		{
			name: "a key that cannot be deferred",
			row:  constraintRow{name: "FK_A", generated: "USER NAME", kind: "R", deferrable: "NOT DEFERRABLE", deferred: "IMMEDIATE"},
		},
		{
			name:       "a deferrable key checked at once",
			row:        constraintRow{name: "FK_B", generated: "USER NAME", kind: "R", deferrable: "DEFERRABLE", deferred: "IMMEDIATE"},
			deferrable: true, initially: "immediate",
		},
		{
			name:       "a deferrable key checked at commit",
			row:        constraintRow{name: "FK_C", generated: "USER NAME", kind: "R", deferrable: "DEFERRABLE", deferred: "DEFERRED"},
			deferrable: true, initially: "deferred",
		},
		{
			name:          "a CHECK Oracle named",
			row:           constraintRow{name: "SYS_C008933", generated: "GENERATED NAME", kind: "C", condition: "id > 0", deferrable: "NOT DEFERRABLE", deferred: "IMMEDIATE"},
			generatedName: true,
		},
		{
			name:       "a deferred CHECK",
			row:        constraintRow{name: "CK_D", generated: "USER NAME", kind: "C", condition: "id > 0", deferrable: "DEFERRABLE", deferred: "DEFERRED", status: "ENABLED"},
			deferrable: true, initially: "deferred",
		},
		{
			name:     "a disabled CHECK",
			row:      constraintRow{name: "CK_OFF", generated: "USER NAME", kind: "C", condition: "id > 0", deferrable: "NOT DEFERRABLE", deferred: "IMMEDIATE", status: "DISABLED"},
			disabled: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			reader := &Reader{schema: "APP"}

			got := reader.newConstraint(tt.row, nil)

			c.Assert(got.Deferrable, qt.Equals, tt.deferrable)
			c.Assert(got.Initially, qt.Equals, tt.initially)
			c.Assert(got.GeneratedName, qt.Equals, tt.generatedName)
			c.Assert(got.Disabled, qt.Equals, tt.disabled)
		})
	}
}

// TestMarkKeyColumns_MarksANotNullThatOnlyTheKeyHolds pins the fact the
// planner needs when it drops a key: Oracle reports `id NUMBER(10) PRIMARY KEY`
// and `id NUMBER(10) NOT NULL PRIMARY KEY` alike, as NOT NULL, and only the
// second keeps it once the key is gone. A column is marked when it is a key
// column, is NOT NULL, and holds no NOT NULL constraint of its own.
func TestMarkKeyColumns_MarksANotNullThatOnlyTheKeyHolds(t *testing.T) {
	tests := []struct {
		name   string
		column catalog.Column
		stated map[string]map[string]bool
		want   bool
	}{
		{
			name:   "a key column with no constraint of its own",
			column: catalog.Column{Name: "ID", IsNullable: "NO"},
			want:   true,
		},
		{
			name:   "a key column with its own NOT NULL",
			column: catalog.Column{Name: "ID", IsNullable: "NO"},
			stated: map[string]map[string]bool{"T": {"ID": true}},
		},
		{
			name:   "a NOT NULL stated on another table",
			column: catalog.Column{Name: "ID", IsNullable: "NO"},
			stated: map[string]map[string]bool{"OTHER": {"ID": true}},
			want:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			schema := &catalog.Database{
				Tables:      []catalog.Table{{Name: "T", Columns: []catalog.Column{tt.column}}},
				Constraints: []catalog.Constraint{{Name: "SYS_C1", TableName: "T", Type: "PRIMARY KEY", ColumnNames: []string{"ID"}}},
			}

			markKeyColumns(schema, tt.stated)

			c.Assert(schema.Tables[0].Columns[0].IsPrimaryKey, qt.IsTrue)
			c.Assert(schema.Tables[0].Columns[0].NotNullFromKey, qt.Equals, tt.want)
		})
	}
}

// TestMarkKeyColumns_LeavesOtherColumnsUnmarked is the control: a nullable key
// column cannot be NOT NULL through its key, and a column outside the key has
// no key to lose.
func TestMarkKeyColumns_LeavesOtherColumnsUnmarked(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{{Name: "T", Columns: []catalog.Column{
			{Name: "ID", IsNullable: "YES"},
			{Name: "N", IsNullable: "NO"},
		}}},
		Constraints: []catalog.Constraint{{Name: "SYS_C1", TableName: "T", Type: "PRIMARY KEY", ColumnNames: []string{"ID"}}},
	}

	markKeyColumns(schema, nil)

	c.Assert(schema.Tables[0].Columns[0].NotNullFromKey, qt.IsFalse)
	c.Assert(schema.Tables[0].Columns[1].NotNullFromKey, qt.IsFalse)
}

// TestStatedNotNullQuery_ReadsEveryNotNullConstraint holds the query to both
// kinds of name: constraintQuery leaves the NOT NULL rows out, so
// this is the only read that sees them, and a name the declaration chose is a
// NOT NULL of the column's own as well.
func TestStatedNotNullQuery_ReadsEveryNotNullConstraint(t *testing.T) {
	c := qt.New(t)

	c.Assert(statedNotNullQuery, qt.Contains, columnNotNullCondition)
	c.Assert(statedNotNullQuery, qt.Contains, "c.table_name NOT LIKE 'BIN$%'")
	c.Assert(statedNotNullQuery, qt.Not(qt.Contains), "GENERATED")
	c.Assert(constraintQuery, qt.Contains, "AND NOT (c.constraint_type = 'C' AND ("+columnNotNullCondition+"))")
}
