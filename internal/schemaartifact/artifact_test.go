package schemaartifact_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	"oras.land/oras-go/v2/content/memory"

	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/sqlschema"
)

func TestPushToPullFrom_RoundTrip(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	db := usersDatabase()
	db.Sequences = []schemamodel.Sequence{{Name: "users_id_seq"}}
	db.Tables[0].APIName = "Account"
	db.Tables[0].APINames = schemamodel.TargetNames{
		OpenAPI:  "AccountDocument",
		GraphQL:  "AccountNode",
		Protobuf: "account_record",
	}
	db.Fields[1].APIName = "emailAddress"
	db.Fields[1].APINames = schemamodel.TargetNames{
		OpenAPI:  "emailDocument",
		GraphQL:  "emailNode",
		Protobuf: "email_value",
	}
	db.Fields[1].APIType = "string"
	db.Fields[1].APIExpose = "read"

	pushed, err := schemaartifact.PushTo(context.Background(), store, db, schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(),
		Tags:             []string{"stable"},
		Latest:           true,
		GeneratedVersion: true,
		Now: func() time.Time {
			return time.Date(2026, time.July, 28, 9, 10, 11, 0, time.UTC)
		},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(pushed.Version, qt.Matches, `v20260728091011-[A-Z2-7]+`)
	c.Assert(pushed.Tags, qt.DeepEquals, []string{pushed.Version, "stable", "latest"})

	pulled, err := schemaartifact.PullFrom(context.Background(), store, "latest", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Database.Tables, qt.HasLen, 1)
	c.Assert(pulled.Database.Tables[0].Name, qt.Equals, "users")
	c.Assert(pulled.Database.Tables[0].APIName, qt.Equals, "Account")
	c.Assert(pulled.Database.Tables[0].APINames, qt.DeepEquals, db.Tables[0].APINames)
	c.Assert(pulled.Database.Sequences, qt.HasLen, 1)
	c.Assert(pulled.Database.Sequences[0].Name, qt.Equals, "users_id_seq")
	c.Assert(pulled.Database.Fields, qt.HasLen, 2)
	// The declared order, which the fixture writes as id then email. An HCL
	// renderer that sorts columns by name on the way into the artifact makes it
	// the alphabetical one instead (stokaro/ptah#2085).
	c.Assert(
		[]string{pulled.Database.Fields[0].Name, pulled.Database.Fields[1].Name},
		qt.DeepEquals,
		[]string{"id", "email"},
	)
	c.Assert(pulled.Database.Fields[1].APIName, qt.Equals, "emailAddress")
	c.Assert(pulled.Database.Fields[1].APINames, qt.DeepEquals, db.Fields[1].APINames)
	c.Assert(pulled.Database.Fields[1].APIType, qt.Equals, "string")
	c.Assert(pulled.Database.Fields[1].APIExpose, qt.Equals, "read")
	data, err := fs.ReadFile(pulled.FileSystem, schemaartifact.FileName)
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Contains, `table "users"`)
	c.Assert(string(data), qt.Contains, `openapi_name = "AccountDocument"`)
	c.Assert(string(data), qt.Contains, `api_expose = "read"`)
}

func TestCapture_FailurePath(t *testing.T) {
	t.Run("nil database", func(t *testing.T) {
		c := qt.New(t)
		snapshot, err := schemaartifact.Capture(t.Context(), nil, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
		c.Assert(err, qt.ErrorMatches, "schema database is required")
		c.Assert(snapshot, qt.IsNil)
	})

	// A declaration whose file was never read is refused by name. Publishing it
	// as a table with no rows would be the loss the refusal used to name, moved
	// one step later and made silent.
	t.Run("managed data that was never read", func(t *testing.T) {
		c := qt.New(t)
		db := usersDatabase()
		db.ManagedData = []schemamodel.ManagedData{{Table: "users", Keys: []string{"id"}, File: "users.yaml"}}
		snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
		c.Assert(err, qt.ErrorMatches, `managed data for table users was never read from users.yaml`)
		c.Assert(snapshot, qt.IsNil)
	})

	t.Run("role password", func(t *testing.T) {
		c := qt.New(t)
		db := usersDatabase()
		db.Roles = []schemamodel.Role{{Name: "app_user", Password: "secret"}}
		snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
		c.Assert(err, qt.ErrorMatches, `schema artifact cannot contain password for role "app_user"`)
		c.Assert(snapshot, qt.IsNil)
	})

	t.Run("lossy HCL export", func(t *testing.T) {
		c := qt.New(t)
		db := usersDatabase()
		db.Indexes = []schemamodel.Index{{Name: "missing_idx", TableName: "missing"}}
		snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
		c.Assert(err, qt.ErrorMatches, "(?s).*schema artifact cannot be rendered without loss:.*index missing_idx.*")
		c.Assert(snapshot, qt.IsNil)
	})

	// A SQL schema file's REVOKE GRANT OPTION FOR has no HCL spelling. An
	// artifact without it takes no option from a role the schema does not
	// manage, so it is refused rather than published as a weaker schema.
	t.Run("a revoked grant option", func(t *testing.T) {
		c := qt.New(t)
		db := usersDatabase()
		db.Grants = []schemamodel.Grant{{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "users", GrantOptionRevoked: true}}
		snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
		c.Assert(err, qt.ErrorMatches, "(?s).*schema artifact cannot be rendered without loss:.*REVOKE GRANT OPTION FOR SELECT ON TABLE users cannot be represented.*")
		c.Assert(snapshot, qt.IsNil)
	})
}

func TestCapturePreservesSystemExtensionPlacementWithoutDeclaringIt(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("plpgsql"), pgextension.DesiredExtension{Schema: "pg_catalog", Version: "1.0", IfNotExists: true})))),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired))}

	snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	data, err := fs.ReadFile(snapshot, schemaartifact.FileName)
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Not(qt.Contains), `schema "pg_catalog"`)
	c.Assert(string(data), qt.Not(qt.Contains), `schema = schema.pg_catalog`)
	c.Assert(string(data), qt.Contains, `schema = "pg_catalog"`)
}

// TestCapture_AnIndexKeyKeepsItsClauses captures a schema whose index keys
// state a collation, which HCL has no attribute for. The artifact holds the
// text of each key, so nothing is lost and nothing is refused.
func TestCapture_AnIndexKeyKeepsItsClauses(t *testing.T) {
	c := qt.New(t)
	db := usersDatabase()
	db.Indexes = []schemamodel.Index{{
		StructName: db.Tables[0].StructName, Name: "users_key", Parts: []schemamodel.IndexPart{
			{Name: "id", Desc: true}, {Name: "email", Collation: "C"}, {Expr: "lower(email)", Collation: `"app"."Mixed"`},
		},
	}}

	snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())

	c.Assert(err, qt.IsNil)
	data, err := fs.ReadFile(snapshot, schemaartifact.FileName)
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Contains, `expr = "\"email\" COLLATE \"C\""`)
	c.Assert(string(data), qt.Contains, `expr = "(lower(email)) COLLATE \"app\".\"Mixed\""`)
}

func TestPullToFile_RejectsExistingOutputBeforeNetwork(t *testing.T) {
	c := qt.New(t)
	output := filepath.Join(t.TempDir(), "schema.hcl")
	err := os.WriteFile(output, []byte("existing"), 0o600)
	c.Assert(err, qt.IsNil)

	_, _, err = schemaartifact.PullToFile(
		context.Background(),
		"oci://registry.invalid/acme/schema:latest",
		output,
		ociartifact.ClientOptions{},
		coverage.Vocabulary{},
		builtintest.Runtime().HCL(),
	)

	c.Assert(err, qt.ErrorMatches, "schema artifact output already exists: .*")
}

func usersDatabase() *schemamodel.Database {
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", FieldName: "ID", Name: "id", Type: "bigint", Primary: true},
			{StructName: "User", FieldName: "Email", Name: "email", Type: "text", Unique: true},
		},
	}
	schemamodel.Finalize(db)
	return db
}

// TestPushTo_WritesOnlyTheTagItWasGiven pins the default. A publish and an
// alias move are two operations, and a publish that also moved latest was
// promoting whatever had just been built without being asked.
func TestPushTo_WritesOnlyTheTagItWasGiven(t *testing.T) {
	c := qt.New(t)
	store := memory.New()

	pushed, err := schemaartifact.PushTo(context.Background(), store, usersDatabase(),
		schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Tags: []string{"release"}})

	c.Assert(err, qt.IsNil)
	c.Assert(pushed.Version, qt.Equals, "",
		qt.Commentf("no version was asked for, so none was invented"))
	c.Assert(pushed.Tags, qt.DeepEquals, []string{"release"})
	_, err = schemaartifact.PullFrom(context.Background(), store, "latest", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNotNil, qt.Commentf("latest must not have been moved onto this push"))
}

// TestCapture_KeepsAnOwnersLimitInTheHeader captures a description's record
// of a change feed it did not describe in the artifact's header, through the
// coverage vocabulary of the owner that registers the kind, so the published
// schema does not read as complete.
func TestCapture_KeepsAnOwnersLimitInTheHeader(t *testing.T) {
	c := qt.New(t)
	db := usersDatabase()
	db.NotDescribed = coverage.Set{}.With(coverage.Object{Kind: "changefeed", Name: "app.users", Reason: coverage.Unsupported,
		Provenance: coverage.Observed})
	owner := must.Must(engine.New(engine.Provider{ID: "example.org/feeds", CoverageKinds: []coverage.Kind{"changefeed"}}))

	snapshot, err := schemaartifact.Capture(t.Context(), db, nil, owner.CoverageVocabulary(), builtintest.Runtime().HCL())

	c.Assert(err, qt.IsNil)
	data, err := fs.ReadFile(snapshot, schemaartifact.FileName)
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Contains, `// ptah:not-described changefeed reason=unsupported provenance=observed "app.users"`+"\n")
}

func TestCaptureSQLSettings(t *testing.T) {
	for _, tc := range []struct{ dialect, ddl string }{
		{"mysql", "id int primary key, ts timestamp default current_timestamp on update current_timestamp"},
		{"mariadb", "id int primary key, ts timestamp default current_timestamp() on update current_timestamp()"},
		{"mysql", "id int primary key,s varchar(10) character set latin1"},
		{"mysql", "id int primary key,s text,fulltext key f(s) with parser ngram"},
		{"sqlserver", "id bigint identity(5,2) primary key"},
		{"sqlserver", "id bigint identity(1,1) primary key"},
	} {
		t.Run(tc.ddl, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			db, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t("+tc.ddl+");"), tc.dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			snapshot, err := schemaartifact.Capture(t.Context(), &db, nil, coverage.Vocabulary{}, runtime.HCL())
			c.Assert(err, qt.IsNil)
			c.Assert(snapshot, qt.IsNotNil)
		})
	}
}

// A pulled schema names its primary key as the source does, where a server of the
// dialect keeps the name, and the HCL is read for the same dialect.
func TestPushToPullFrom_KeepsThePrimaryKeyName(t *testing.T) {
	for dialect, want := range map[string]string{
		"postgres": "pk_orders", "sqlserver": "pk_orders", "oracle": "pk_orders", "sqlite": "pk_orders", "mysql": "", "mariadb": "",
	} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			db, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE orders (id INT NOT NULL, CONSTRAINT pk_orders PRIMARY KEY (id));"),
				dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			store := memory.New()

			_, err = schemaartifact.PushTo(t.Context(), store, &db, schemaartifact.PushOptions{Version: "v1", Dialect: dialect, HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil)
			pulled, err := schemaartifact.PullFrom(t.Context(), store, "v1", coverage.Vocabulary{}, runtime.HCL())

			c.Assert(err, qt.IsNil)
			c.Assert(pulled.Database.Tables[0].PrimaryKeyName, qt.Equals, want)
			data := must.Must(fs.ReadFile(pulled.FileSystem, schemaartifact.FileName))
			_, err = atlashcl.ParseWithOptions(t.Context(), data, schemaartifact.FileName, atlashcl.Options{Dialect: dialect, HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil)
		})
	}
}

// The order in which a file states the constraints of a table decides nothing
// about its schema, so each order is published: the frontend reads a foreign key
// of one column onto the column, and numbers the names of CHECKs without one.
func TestCaptureSQL_TakesConstraintsInEveryOrder(t *testing.T) {
	checks := make([]string, 12)
	for i := range checks {
		checks[i] = fmt.Sprintf("CHECK (a > %d)", i)
	}
	for name, constraints := range map[string]string{
		"a check before a key of one column":  "CONSTRAINT ck CHECK (a > 0), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p (id)",
		"a check before a key of two columns": "CONSTRAINT zk CHECK (a > 0), CONSTRAINT fk FOREIGN KEY (a, b) REFERENCES p (x, y)",
		"two keys on one column":              "CONSTRAINT f2 FOREIGN KEY (a) REFERENCES p (id), CONSTRAINT f1 FOREIGN KEY (a) REFERENCES p (id)",
		"keys without a name":                 "FOREIGN KEY (b) REFERENCES p (id), CHECK (b > 0), FOREIGN KEY (a) REFERENCES p (id)",
		"checks without a name":               "CONSTRAINT t_b CHECK (b > 0), CHECK (a > 5), CONSTRAINT ck CHECK (b > 1), CHECK (a < 9)",
		"many checks without a name":          strings.Join(checks, ", "),
	} {
		for _, dialect := range []string{"postgres", "mysql", "mariadb", "sqlite", "sqlserver", "oracle"} {
			t.Run(name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)
				runtime := builtintest.Runtime()
				sql := "CREATE TABLE p (id INT PRIMARY KEY, x INT NOT NULL, y INT NOT NULL, CONSTRAINT up UNIQUE (x, y));\n" +
					"CREATE TABLE t (a INT, b INT, " + constraints + ");"
				db, _, err := sqlschema.ReadWith(t.Context(), []byte(sql), dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
				c.Assert(err, qt.IsNil)

				snapshot, err := schemaartifact.Capture(t.Context(), &db, nil, coverage.Vocabulary{}, runtime.HCL())

				c.Assert(err, qt.IsNil)
				data := string(must.Must(fs.ReadFile(snapshot, schemaartifact.FileName)))
				c.Assert(strings.Count(data, "check ")+strings.Count(data, "foreign_key "), qt.Equals,
					strings.Count(constraints, "CHECK")+strings.Count(constraints, "FOREIGN KEY"))
			})
		}
	}
}

// A published schema keeps what the owners of these settings and objects
// declare, and reads back as the schema the SQL file states.
func TestCaptureSQL_KeepsWhatOwnersDeclare(t *testing.T) {
	for _, tc := range []struct{ dialect, sql, want string }{
		{"mysql", "CREATE TABLE t (id int PRIMARY KEY) SECONDARY_ENGINE=RAPID;", `override "secondary_engine" {` + "\n      value = \"RAPID\""},
		{"mysql", "CREATE TABLE t (id int PRIMARY KEY) SECONDARY_ENGINE=NULL;", `override "secondary_engine" {` + "\n      value = \"NULL\""},
		{"mysql", "CREATE TABLE t (id int PRIMARY KEY, a int NOT SECONDARY);", `override "secondary" {` + "\n        value = \"false\""},
		{"postgres", `CREATE AGGREGATE total("My X" int) (SFUNC = int4pl, STYPE = int);`, `arg "My X" {`},
		{"postgres", `CREATE AGGREGATE total(int) (SFUNC = "add_square", STYPE = int, FINALFUNC = "fin", COMBINEFUNC = "app"."Join");`, `state_func = "add_square"`},
		{"postgres", `CREATE AGGREGATE total(int) (SFUNC = ADD_SQUARE, STYPE = int);`, `state_func = "add_square"`},
		{"postgres", `CREATE AGGREGATE total(int) (SFUNC = "int", STYPE = int);`, `state_func = "\"int\""`},
		{"postgres", "CREATE FUNCTION f(int, int) RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE AGGREGATE total(int) (SFUNC = f, STYPE = int);", `state_func = "f"`},
		{"postgres", "CREATE SCHEMA app; CREATE FUNCTION app.f(int, int) RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE AGGREGATE app.total(int) (SFUNC = app.f, STYPE = int);", `state_func = "app.f"`},
		{"clickhouse", "CREATE ROLE r; CREATE SETTINGS PROFILE p SETTINGS max_threads = 8 CONST TO r;", "to = [role.r]"},
		{"clickhouse", "CREATE NAMED COLLECTION c AS password = 'hunter2';", `value = "$PTAH_SECRET_COLLECTION_C_PASSWORD"`},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			db, _, err := sqlschema.ReadWith(t.Context(), []byte(tc.sql), tc.dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)

			snapshot, err := schemaartifact.Capture(t.Context(), &db, nil, coverage.Vocabulary{}, runtime.HCL())

			c.Assert(err, qt.IsNil)
			data := must.Must(fs.ReadFile(snapshot, schemaartifact.FileName))
			c.Assert(string(data), qt.Contains, tc.want)
			c.Assert(string(data), qt.Not(qt.Contains), "hunter2")
		})
	}
}
