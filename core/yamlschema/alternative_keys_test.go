package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlschema"
)

func TestParse_RefusesAlternativeKeysOnOneEntry_FailurePath(t *testing.T) {
	tests := []struct {
		name, document, wantErr string
	}{
		{
			name: "grant privileges", document: "grants: {g: {role: app, privilege: SELECT, privileges: [DELETE], on_table: t}}",
			wantErr: `(?s).*grant "g" sets both privilege and privileges.*`,
		},
		{
			name: "revoke privileges", document: "revokes: {r: {role: app, privilege: [SELECT], privileges: [DELETE], on_table: t}}",
			wantErr: `(?s).*revoke "r" sets both privilege and privileges.*`,
		},
		{
			name: "top-level index columns", document: "indexes: {i: {table: t, fields: [a], columns: [b]}}",
			wantErr: `(?s).*index "i" sets both fields and columns.*`,
		},
		{
			name: "table-local index predicate", document: "tables: {t: {indexes: {i: {columns: [a], where: a IS NULL, condition: a IS NOT NULL}}}}",
			wantErr: `(?s).*index "i" sets both where and condition.*`,
		},
		{
			name: "empty routine parameters", document: "functions: {f: {parameters: '', params: b int, returns: int, body: SELECT 1}}",
			wantErr: `(?s).*function "f" sets both parameters and params.*`,
		},
		{
			name: "column defaults", document: "tables: {t: {columns: {n: {type: int, default: '', default_expr: now}}}}",
			wantErr: `(?s).*line 1: column "n" sets both default and default_expr.*`,
		},
		{
			name: "unknown column dialect", document: "tables: {t: {columns: {n: {type: int, platform: {postgresq: {type: TEXT}}}}}}",
			wantErr: `(?s).*line 1: .*postgresq.*`,
		},
		{
			name: "unknown table dialect", document: "tables: {t: {platform: {postgresq: {unlogged: true}}}}",
			wantErr: `(?s).*line 1: .*postgresq.*`,
		},
		{
			name: "column nullability", document: "tables: {t: {columns: {a: {type: int, nullable: true, not_null: true}}}}",
			wantErr: `(?s).*column "a" sets both nullable and not_null.*`,
		},
		{
			name: "column nullability under fields", document: "tables: {t: {fields: {a: {type: int, nullable: false, not_null: false}}}}",
			wantErr: `(?s).*column "a" sets both nullable and not_null.*`,
		},
		{
			name: "null index predicate", document: "indexes: {i: {table: t, columns: [a], where: null, condition: a IS NULL}}",
			wantErr: `(?s).*index "i" sets both where and condition.*`,
		},
		{
			name: "privileges inherited by a merge", document: "grants: {g: {<<: {privilege: SELECT}, role: app, privileges: [DELETE], on_table: t}}",
			wantErr: `(?s).*grant "g" sets both privilege and privileges.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := yamlschema.Parse(t.Context(), noOwners, []byte(test.document))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestParse_RefusesColumnIndexShorthand_FailurePath(t *testing.T) {
	c := qt.New(t)
	document := "tables: {users: {columns: {email: {type: text, index: true}}}}"

	db, err := yamlschema.Parse(t.Context(), noOwners, []byte(document))

	c.Assert(err, qt.ErrorMatches, `(?s).*column "email".*table "users".*index.*indexes.*`)
	c.Assert(db, qt.IsNil)
}
