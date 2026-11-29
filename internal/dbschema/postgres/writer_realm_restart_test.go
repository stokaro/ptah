package postgres_test

import (
	"cmp"
	"database/sql/driver"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// realmCatalog answers a realm cleanup as [postgresRealmQuery] does, from a
// catalog the cleanup's own statements change: a schema exists from its
// CREATE SCHEMA to its DROP SCHEMA, and every read answers with the schemas
// that exist when it runs. GRANT, REVOKE and COMMENT are recorded and change
// nothing.
type realmCatalog struct {
	realm   *postgresRealmQuery
	schemas map[string]catalogSchema
	// unlisted are schemas the cleanup's first read of the user schemas leaves
	// out although they exist, as a read does that ran before an earlier
	// attempt's CREATE SCHEMA landed. Every later read lists them.
	unlisted []string
	// appears holds a schema another statement creates just before this
	// cleanup's CREATE SCHEMA of the same name, which then fails with 42P06.
	appears map[string]catalogSchema
	// phantomCreates is how many times a CREATE SCHEMA of an absent schema
	// fails with 42P06 and changes nothing, as YugabyteDB 2026.1.2 answered
	// one right after the session dropped the schema.
	phantomCreates int
	// lostCreates is how many times a CREATE SCHEMA of an absent schema
	// succeeds and changes nothing.
	lostCreates int
	// committed answers a statement with its error once the statement has
	// taken effect, the first time it runs: YugabyteDB answers a DDL statement
	// that committed with 40001 when the catalog changed under it.
	committed map[string]error
	// refused answers a statement with its error and changes nothing.
	refused map[string]error
	// vanishes names the schema that goes away once a statement succeeds, as
	// it would if another session dropped it right then.
	vanishes   map[string]string
	statements []string
	attempts   int
}

// catalogSchema is a schema of a [realmCatalog].
type catalogSchema struct {
	owner         string
	defaultAccess bool
	privileges    [][]driver.Value
	comment       string
}

// newRealmCatalog is a [realmCatalog] of a server reporting version that
// holds schemas.
func newRealmCatalog(version string, schemas map[string]catalogSchema) *realmCatalog {
	realm := newPostgresRealmMetadataQuery()
	realm.version = version
	realm.metadata, realm.privileges, realm.publicObjects, realm.defaultACLs = nil, nil, nil, nil
	return &realmCatalog{realm: realm, schemas: schemas}
}

func (r *realmCatalog) query(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	r.attempts += strings.Count(query, "SELECT version()")
	var first, listed [][]driver.Value
	r.realm.schemaMetadata = make(map[string][][]driver.Value, len(r.schemas))
	r.realm.schemaPrivileges = make(map[string][][]driver.Value, len(r.schemas))
	for _, name := range slices.Sorted(maps.Keys(r.schemas)) {
		schema := r.schemas[name]
		r.realm.schemaMetadata[name] = [][]driver.Value{{schema.owner, schema.defaultAccess, schema.comment}}
		r.realm.schemaPrivileges[name] = schema.privileges
		listed = append(listed, []driver.Value{name})
		if !slices.Contains(r.unlisted, name) {
			first = append(first, []driver.Value{name})
		}
	}
	// The realm fake answers its first read of the user schemas with
	// initialSchemas and every later one with finalSchemas.
	r.realm.initialSchemas, r.realm.finalSchemas = first, listed
	return r.realm.query(query, args)
}

func (r *realmCatalog) exec(query string, _ []driver.NamedValue) (driver.Result, error) {
	r.statements = append(r.statements, query)
	if err, refused := r.refused[query]; refused {
		return nil, err
	}
	if dropped, ok := strings.CutPrefix(query, "DROP SCHEMA IF EXISTS "); ok {
		delete(r.schemas, strings.Trim(strings.TrimSuffix(dropped, " RESTRICT"), `"`))
	}
	if created, ok := strings.CutPrefix(query, "CREATE SCHEMA "); ok {
		if err := r.create(created); err != nil {
			return nil, err
		}
	}
	if err, committed := r.committed[query]; committed {
		delete(r.committed, query)
		return nil, err
	}
	delete(r.schemas, r.vanishes[query])
	return driver.RowsAffected(0), nil
}

// create adds the schema a CREATE SCHEMA statement names, owned by the role
// its AUTHORIZATION clause names or by the connecting role. It fails with
// 42P06 when the schema exists, and as [realmCatalog.phantomCreates] and
// [realmCatalog.lostCreates] say when it does not.
func (r *realmCatalog) create(clause string) error {
	quoted, owner, _ := strings.Cut(clause, " AUTHORIZATION ")
	name := strings.Trim(quoted, `"`)
	if appeared, ok := r.appears[name]; ok {
		delete(r.appears, name)
		r.schemas[name] = appeared
	}
	duplicate := &pgconn.PgError{Severity: "ERROR", Code: "42P06", Message: fmt.Sprintf("schema %q already exists", name)}
	if _, exists := r.schemas[name]; exists {
		return duplicate
	}
	if r.phantomCreates > 0 {
		r.phantomCreates--
		return duplicate
	}
	if r.lostCreates > 0 {
		r.lostCreates--
		return nil
	}
	r.schemas[name] = catalogSchema{owner: cmp.Or(strings.Trim(owner, `"`), "ptah_user"), defaultAccess: true}
	return nil
}

// claimedPublic is "public" with an owner, access list and comment of its
// own, as a dev database's claim records it.
var claimedPublic = dbreset.SchemaState{
	Name:  "public",
	Owner: "app_owner",
	Privileges: []dbreset.SchemaPrivilege{
		{Grantee: "app_owner", Privilege: "CREATE"},
		{Grantee: "app_owner", Privilege: "USAGE"},
		{Grantee: "app_reader", Privilege: "USAGE", GrantOption: true},
		{Grantee: "PUBLIC", Privilege: "USAGE"},
	},
	Comment: "application root",
}

// catalogPublic is [claimedPublic] as the catalog holds it.
func catalogPublic() catalogSchema {
	return catalogSchema{
		owner: "app_owner",
		privileges: [][]driver.Value{
			{"app_owner", "CREATE", false},
			{"app_owner", "USAGE", false},
			{"app_reader", "USAGE", true},
			{"PUBLIC", "USAGE", false},
		},
		comment: "application root",
	}
}

// publicCreatedBare is "public" as CREATE SCHEMA ... AUTHORIZATION "app_owner"
// leaves it, before the statements that give it [claimedPublic]'s access list
// and comment.
var publicCreatedBare = catalogSchema{owner: "app_owner", defaultAccess: true}

// publicAccess are the statements that give "public", created by
// "app_owner", the access list and comment of [claimedPublic].
var publicAccess = []string{
	`REVOKE ALL PRIVILEGES ON SCHEMA "public" FROM PUBLIC`,
	`REVOKE ALL PRIVILEGES ON SCHEMA "public" FROM "app_owner"`,
	`REVOKE ALL PRIVILEGES ON SCHEMA "public" FROM "app_reader"`,
	`GRANT CREATE ON SCHEMA "public" TO "app_owner"`,
	`GRANT USAGE ON SCHEMA "public" TO "app_owner"`,
	`GRANT USAGE ON SCHEMA "public" TO "app_reader" WITH GRANT OPTION`,
	`GRANT USAGE ON SCHEMA "public" TO PUBLIC`,
	`COMMENT ON SCHEMA "public" IS 'application root'`,
}

// A cleanup attempt can find the root schema although its read of the
// schemas did not list it: an earlier attempt's CREATE SCHEMA committed after
// that read, though its client saw 40001. The cleanup returns the schema to
// the state it began with. Created again, it failed with 42P06, which is not
// retried.
func TestWriterDropDatabaseRealm_ReturnsARootSchemaItFindsInPlace(t *testing.T) {
	c := qt.New(t)
	fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": publicCreatedBare})
	fake.unlisted = []string{"public"}
	db := dbtest.OpenWithExec(t, fake.query, fake.exec)
	writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

	err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{
		Server:       dbreset.OwnedServer,
		SchemaStates: []dbreset.SchemaState{claimedPublic},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(fake.statements, qt.DeepEquals, publicAccess)
	c.Assert(slices.Sorted(maps.Keys(fake.schemas)), qt.DeepEquals, []string{"public"})
}

// A schema that appears between the cleanup's read and its CREATE SCHEMA
// fails the statement with 42P06. The cleanup reads the schema again and
// returns it to the state it began with.
func TestWriterDropDatabaseRealm_RereadsARootSchemaThatAppearsBeforeItsCreate(t *testing.T) {
	c := qt.New(t)
	fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
	fake.appears = map[string]catalogSchema{"public": publicCreatedBare}
	db := dbtest.OpenWithExec(t, fake.query, fake.exec)
	writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

	err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

	c.Assert(err, qt.IsNil)
	c.Assert(fake.statements, qt.DeepEquals, slices.Concat(
		[]string{
			`DROP SCHEMA IF EXISTS "public" RESTRICT`,
			`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
		},
		publicAccess,
	))
	c.Assert(fake.attempts, qt.Equals, 1)
}

// An attempt that created the root schema and failed before its grants
// leaves the schema without them. The next attempt restores the schema as the
// first attempt read it, not as it finds it: read again, the schema came back
// owned by its owner alone and PUBLIC lost USAGE on it.
func TestWriterDropDatabaseRealm_RestoresTheRootSchemaTheFirstAttemptRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
		fake.committed = map[string]error{publicAccess[0]: catalogChanged}
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.IsNil)
		c.Assert(fake.statements, qt.DeepEquals, slices.Concat(
			[]string{
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				publicAccess[0],
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
			},
			publicAccess,
		))
		c.Assert(fake.attempts, qt.Equals, 2)
	})
}

// An attempt that dropped "public", which is not the root schema, and failed
// before it came back leaves it absent, so the next attempt finds nothing of
// it to drop. That attempt brings it back as the first attempt read it.
// Without it the cleanup finished with "public" gone, and a migration that
// writes public.users failed with `schema "public" does not exist`.
func TestWriterDropDatabaseRealm_RestoresAPublicSchemaAnEarlierAttemptDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{
			"app":    {owner: "app_owner", defaultAccess: true},
			"public": catalogPublic(),
		})
		fake.committed = map[string]error{`CREATE SCHEMA "app" AUTHORIZATION "app_owner"`: catalogChanged}
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "app")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.IsNil)
		c.Assert(fake.statements, qt.DeepEquals, slices.Concat(
			[]string{
				`DROP SCHEMA IF EXISTS "app" RESTRICT`,
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "app" AUTHORIZATION "app_owner"`,
				`DROP SCHEMA IF EXISTS "app" RESTRICT`,
				`CREATE SCHEMA "app" AUTHORIZATION "app_owner"`,
				`COMMENT ON SCHEMA "app" IS NULL`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
			},
			publicAccess,
		))
		c.Assert(slices.Sorted(maps.Keys(fake.schemas)), qt.DeepEquals, []string{"app", "public"})
		c.Assert(fake.attempts, qt.Equals, 2)
	})
}

// A CREATE SCHEMA can fail with 42P06 while the catalog lists no such schema:
// YugabyteDB 2026.1.2 answered one right after the session dropped "public".
// The cleanup reads the catalog again, finds no schema, and makes the attempt
// again, which creates it. Taken as a schema that exists, it was returned to
// its state with statements that failed with 3F000, and the cleanup ended
// with "public" absent.
func TestWriterDropDatabaseRealm_RetriesARootSchemaTheCatalogDoesNotListAfter42P06(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
		fake.phantomCreates = 1
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.IsNil)
		c.Assert(fake.statements, qt.DeepEquals, slices.Concat(
			[]string{
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
			},
			publicAccess,
		))
		c.Assert(slices.Sorted(maps.Keys(fake.schemas)), qt.DeepEquals, []string{"public"})
		c.Assert(fake.attempts, qt.Equals, 2)
	})
}

// A CREATE SCHEMA that succeeds while the catalog still lists no schema makes
// the attempt again too: the restore checks the catalog after its own
// statements rather than trusting them.
func TestWriterDropDatabaseRealm_RetriesARootSchemaTheCatalogDoesNotListAfterItsCreate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
		fake.lostCreates = 1
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.IsNil)
		c.Assert(fake.statements, qt.DeepEquals, slices.Concat(
			[]string{
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
			},
			publicAccess,
			[]string{`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`},
			publicAccess,
		))
		c.Assert(slices.Sorted(maps.Keys(fake.schemas)), qt.DeepEquals, []string{"public"})
		c.Assert(fake.attempts, qt.Equals, 2)
	})
}

func TestWriterDropDatabaseRealm_RestoresASchemaFailurePath(t *testing.T) {
	t.Run("a schema the catalog never lists after its restore fails the cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := qt.New(t)
			fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
			fake.phantomCreates = 5
			db := dbtest.OpenWithExec(t, fake.query, fake.exec)
			writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

			err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

			c.Assert(err, qt.ErrorMatches, `(?s)restore schema "public": the catalog lists no such schema after the restore\n`+
				`failed to recreate schema "public": ERROR: schema "public" already exists \(SQLSTATE 42P06\); `+
				`the cleanup gave up after 5 attempts`)
			c.Assert(fake.statements, qt.DeepEquals, []string{
				`DROP SCHEMA IF EXISTS "public" RESTRICT`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
				`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
			})
			c.Assert(fake.schemas, qt.HasLen, 0)
			c.Assert(fake.attempts, qt.Equals, 5)
		})
	})
	t.Run("a schema gone after its restore fails the cleanup", func(t *testing.T) {
		c := qt.New(t)
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": publicCreatedBare})
		fake.unlisted = []string{"public"}
		fake.vanishes = map[string]string{publicAccess[len(publicAccess)-1]: "public"}
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{
			Server:       dbreset.OwnedServer,
			SchemaStates: []dbreset.SchemaState{claimedPublic},
		})

		c.Assert(err, qt.ErrorMatches, `PostgreSQL database realm cleanup did not recreate preserved schema "public"`)
		c.Assert(fake.statements, qt.DeepEquals, publicAccess)
		c.Assert(fake.schemas, qt.HasLen, 0)
		c.Assert(fake.attempts, qt.Equals, 1)
	})
	t.Run("a CREATE SCHEMA refused for another reason fails the cleanup", func(t *testing.T) {
		c := qt.New(t)
		refused := &pgconn.PgError{Severity: "ERROR", Code: "42501", Message: "permission denied for database ptah_test"}
		fake := newRealmCatalog(yugabyteVersion, map[string]catalogSchema{"public": catalogPublic()})
		fake.refused = map[string]error{`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`: refused}
		db := dbtest.OpenWithExec(t, fake.query, fake.exec)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.ErrorIs, error(refused))
		c.Assert(err, qt.ErrorMatches, `failed to recreate schema "public": ERROR: permission denied for database ptah_test \(SQLSTATE 42501\)`)
		c.Assert(fake.statements, qt.DeepEquals, []string{
			`DROP SCHEMA IF EXISTS "public" RESTRICT`,
			`CREATE SCHEMA "public" AUTHORIZATION "app_owner"`,
		})
		c.Assert(fake.attempts, qt.Equals, 1)
	})
}
