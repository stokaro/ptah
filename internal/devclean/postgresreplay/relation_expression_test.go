package postgresreplay_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// PostgreSQL writes a relation as `name`, `name *`, `ONLY name` or `ONLY
// (name)`, and each item of a list of relations on its own. PostgreSQL 16.16
// takes each statement below written over tables of the dev database.
func TestGuard_RelationExpression_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
	}{
		{"TRUNCATE", []string{`TRUNCATE ONLY (app.a)`, `TRUNCATE TABLE ONLY(app.a), ONLY (app.b), app.c *, ONLY app.d`}},
		{"UPDATE", []string{`UPDATE ONLY (app.a) AS x SET a = 1`, `UPDATE app.a * SET a = 1`}},
		{"DELETE", []string{`DELETE FROM ONLY (app.a) x WHERE true`, `DELETE FROM app.a *`}},
		{"MERGE", []string{`MERGE INTO ONLY (app.a) t USING ONLY (app.b) s ON true WHEN MATCHED THEN DELETE`}},
		{"ALTER TABLE", []string{
			`ALTER TABLE ONLY (app.a) ADD COLUMN c int`,
			`ALTER TABLE IF EXISTS ONLY (app.a) DROP COLUMN c`,
			`ALTER TABLE app.a * RENAME COLUMN b TO c`,
		}},
		{"LOCK", []string{`LOCK TABLE ONLY (app.a), ONLY app.b, app.c * IN SHARE MODE`, `LOCK app.a, ONLY (app.b)`}},
		{"CREATE INDEX", []string{`CREATE INDEX ON ONLY (app.a) (a)`, `CREATE INDEX ON app.a * (a)`}},
		{"CREATE STATISTICS", []string{`CREATE STATISTICS app.s ON a, b FROM ONLY (app.a)`}},
		{"a write through a view of one relation with a catalog filter", []string{
			`CREATE VIEW app.mine AS SELECT * FROM ONLY (app.docs) WHERE owner IN (SELECT rolname FROM pg_authid)`,
			`DELETE FROM app.mine WHERE id = 1`,
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			acceptAll(c, sessionBoundGuard(c, "postgres"), test.statements)
		})
	}
}

// Each spelling of a relation of pg_catalog is refused where the bare name is,
// alone or as a later item of a list.
func TestGuard_RelationExpression_FailurePath(t *testing.T) {
	const (
		mutation = `postgres migration replay rejects protected namespace "pg_catalog" mutation` + refusalEnd
		lock     = `postgres migration replay rejects LOCK of protected namespace "pg_catalog"` + refusalEnd
	)
	tests := []struct {
		name      string
		dialect   string
		statement string
		wantErr   string
	}{
		{"TRUNCATE ONLY in parentheses", "postgres", `TRUNCATE ONLY (pg_catalog.pg_description)`, mutation},
		{"TRUNCATE TABLE ONLY against its parenthesis", "postgres", `TRUNCATE TABLE ONLY(pg_catalog.pg_description)`, mutation},
		{"TRUNCATE ONLY a quoted name", "postgres", `TRUNCATE ONLY ("pg_catalog" . "pg_description")`, mutation},
		{"TRUNCATE a later ONLY", "postgres", `TRUNCATE app.a, ONLY pg_catalog.pg_description`, mutation},
		{"TRUNCATE a later ONLY in parentheses", "postgres", `TRUNCATE ONLY (app.a), ONLY (pg_catalog.pg_description)`, mutation},
		{"TRUNCATE a later descendant mark", "postgres", `TRUNCATE app.a *, pg_catalog.pg_description *`, mutation},
		{"TRUNCATE ONLY a name without a schema", "postgres", `TRUNCATE app.a, ONLY (pg_description)`,
			`postgres migration replay rejects protected namespace "pg_catalog" mutation through the unqualified name "pg_description"` +
				refusalEnd + qualify},
		{"UPDATE ONLY", "postgres", `UPDATE ONLY (pg_catalog.pg_description) AS x SET description = ''`, mutation},
		{"UPDATE descendant mark", "postgres", `UPDATE pg_catalog.pg_description * SET description = ''`, mutation},
		{"DELETE ONLY", "postgres", `DELETE FROM ONLY (pg_catalog.pg_description)`, mutation},
		{"DELETE descendant mark", "postgres", `DELETE FROM pg_catalog.pg_description *`, mutation},
		{"DELETE in a common table expression", "postgres",
			`WITH d AS (DELETE FROM ONLY (pg_catalog.pg_description) RETURNING 1) SELECT 1`, mutation},
		{"UPDATE under EXPLAIN ANALYZE", "postgres",
			`EXPLAIN ANALYZE UPDATE ONLY (pg_catalog.pg_description) SET description = ''`, mutation},
		{"DELETE in a rule's action", "postgres",
			`CREATE RULE r AS ON INSERT TO app.a DO ALSO DELETE FROM ONLY (pg_catalog.pg_description)`, mutation},
		{"DELETE in a function's SQL text", "postgres",
			`SELECT query_to_xml('DELETE FROM ONLY (pg_catalog.pg_description) RETURNING 1', true, false, '')`,
			`postgres migration replay rejects protected namespace "pg_catalog" mutation in the SQL that function "query_to_xml" runs` +
				refusalEnd},
		{"MERGE ONLY", "postgres",
			`MERGE INTO ONLY (pg_catalog.pg_description) t USING app.a s ON true WHEN MATCHED THEN DELETE`, mutation},
		{"MERGE descendant mark", "postgres",
			`MERGE INTO pg_catalog.pg_description * t USING app.a s ON true WHEN MATCHED THEN DELETE`, mutation},
		{"ALTER TABLE ONLY", "postgres", `ALTER TABLE ONLY (pg_catalog.pg_description) ADD COLUMN c int`, mutation},
		{"ALTER TABLE IF EXISTS ONLY", "postgres", `ALTER TABLE IF EXISTS ONLY (pg_catalog.pg_description) DROP COLUMN c`, mutation},
		{"ALTER TABLE ONLY rename", "postgres", `ALTER TABLE ONLY (pg_catalog.pg_description) RENAME TO d`, mutation},
		{"ALTER TABLE ONLY set schema", "postgres", `ALTER TABLE ONLY (pg_catalog.pg_description) SET SCHEMA app`, mutation},
		{"ALTER TABLE descendant mark", "postgres", `ALTER TABLE pg_catalog.pg_description * ADD COLUMN c int`, mutation},
		{"ALTER FOREIGN TABLE ONLY", "postgres", `ALTER FOREIGN TABLE ONLY (pg_catalog.pg_description) ADD COLUMN c int`, mutation},
		{"CREATE INDEX ON ONLY", "postgres", `CREATE INDEX ON ONLY (pg_catalog.pg_description) (objoid)`, mutation},
		{"CREATE INDEX on a descendant mark", "postgres", `CREATE INDEX ON pg_catalog.pg_description * (objoid)`, mutation},
		{"CREATE STATISTICS FROM ONLY", "postgres",
			`CREATE STATISTICS app.s ON objoid, classoid FROM ONLY pg_catalog.pg_description`, mutation},
		{"CREATE STATISTICS FROM ONLY in parentheses", "postgres",
			`CREATE STATISTICS app.s ON objoid, classoid FROM ONLY (pg_catalog.pg_description)`, mutation},
		{"LOCK ONLY", "postgres", `LOCK TABLE ONLY (pg_catalog.pg_description)`, lock},
		{"LOCK a later ONLY", "postgres", `LOCK TABLE app.a, ONLY pg_catalog.pg_description IN SHARE MODE`, lock},
		{"LOCK a later descendant mark", "postgres", `LOCK TABLE app.a *, pg_catalog.pg_description *`, lock},
		{"LOCK ONLY with no name", "postgres", `LOCK TABLE app.a, ONLY`,
			`postgres migration replay rejects LOCK session or transaction state` + refusalEnd},
		{"UPDATE ONLY of another database", "cockroachdb", `UPDATE ONLY (other.public.t) SET a = 1`,
			`cockroachdb migration replay rejects name "other\.public\.t" of another database` + refusalEnd},
		{"TRUNCATE ONLY of another database", "cockroachdb", `TRUNCATE ONLY (other.public.t)`,
			`cockroachdb migration replay rejects name "other\.public\.t" of another database` + refusalEnd},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := sessionBoundGuard(c, test.dialect).Validate(test.statement, databaseScope)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// What a statement changes about a relation written as ONLY (name) is kept, so
// a later write reaches pg_catalog through it.
func TestGuard_RelationExpressionWriteTimeReach_FailurePath(t *testing.T) {
	// The catalog view is created last: the trigger naming it is refused once
	// it exists.
	tables := []string{
		`CREATE TABLE app.parent (id int PRIMARY KEY)`,
		`CREATE TABLE app.child (pid int)`,
		`CREATE TRIGGER child_fk AFTER DELETE ON app.child FOR EACH ROW EXECUTE FUNCTION check_foreign_key(1, 'cascade', 'pid', 'app.descs', 'objoid')`,
	}
	descs := `CREATE VIEW app.descs AS SELECT objoid FROM pg_catalog.pg_description`
	tests := []struct {
		name     string
		setup    []string
		refused  string
		relation string
	}{
		{
			name: "a cascading foreign key added",
			setup: slices.Concat(tables, []string{
				`ALTER TABLE ONLY (app.child) ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES app.parent (id) ON DELETE CASCADE`, descs,
			}),
			refused:  `DELETE FROM app.parent`,
			relation: "parent",
		},
		{
			name:     "a partition attached",
			setup:    slices.Concat(tables, []string{`ALTER TABLE ONLY (app.parent) ATTACH PARTITION app.child DEFAULT`, descs}),
			refused:  `DELETE FROM app.parent`,
			relation: "parent",
		},
		{
			name:     "a table renamed",
			setup:    slices.Concat(tables, []string{`ALTER TABLE ONLY (app.child) RENAME TO renamed`, descs}),
			refused:  `DELETE FROM app.renamed`,
			relation: "renamed",
		},
		{
			name:     "a view of a catalog relation",
			setup:    []string{`CREATE VIEW app.v AS SELECT * FROM ONLY (pg_catalog.pg_authid)`},
			refused:  `UPDATE app.v SET rolcreatedb = true`,
			relation: "v",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := sessionBoundGuard(c, "postgres")
			acceptAll(c, guard, test.setup)
			c.Assert(guard.Validate(test.refused, databaseScope), qt.ErrorMatches,
				`postgres migration replay rejects protected namespace "pg_catalog" mutation through the relation "`+test.relation+`"`+refusalEnd)
		})
	}
}
