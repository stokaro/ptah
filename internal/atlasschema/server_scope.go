package atlasschema

import (
	"context"
	"errors"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/hclext"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemafile"
)

// ErrServerDevDatabase refuses a dev database beside a whole MySQL or MariaDB
// server. A plan for a server creates and drops databases, so its rehearsal
// runs on a whole dev server, which is claimed empty and emptied again; a dev
// database is claimed alone, and a server plan rehearsed there would reach the
// other databases of its server (stokaro/ptah#3789, stokaro/ptah#3885). Where
// the pinned community binary refuses the pair it is refused in its
// words; see [RefuseServerDevDatabase].
var ErrServerDevDatabase = errors.New(
	"a dev database beside a whole MySQL or MariaDB server is refused: the plan creates and drops databases, " +
		"and its rehearsal needs a whole dev server; name no database in --dev-url")

// RefuseServerDevDatabase refuses a dev database beside a whole MySQL or
// MariaDB server, before the dev database is contacted.
//
// The sentence is the pinned community binary v1.3.0's where it refuses the
// same pair, measured on MySQL 8.4.11 and MariaDB 11.8.9 with `schema apply -u
// <server> --dev-url mysql://…/devdb`. A SQL file or a migration directory is
// `cannot diff a schema "devdb" with a database connection`, which the binary
// prints after it replayed the SQL and left its databases on the dev server. A
// document declaring several databases is `cannot use HCL with more than 1
// schema when dev-url is limited to schema "devdb"`. A document declaring one
// database the binary plans, and Ptah refuses with [ErrServerDevDatabase],
// because its plan is rehearsed and the rehearsal needs a whole dev server.
//
// hcl is the owners whose blocks an HCL document may carry, which the count of
// its databases reads past.
func RefuseServerDevDatabase(ctx context.Context, info catalog.ServerInfo, devURL string, desired atlassource.Set, hcl hclext.Set) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	devDatabase, beside := devDatabaseBesideServer(info, devURL)
	switch {
	case !beside:
		return nil
	case devDatabase == "":
		return ErrServerDevDatabase
	case runsSQL(desired):
		return &ServerScopeMismatchError{Database: devDatabase}
	}
	several := declaresSeveralDatabases(ctx, info.Dialect, desired, hcl)
	if err := ctx.Err(); err != nil {
		return err
	}
	if several {
		return &OneDatabaseBesideDocumentError{Flag: "dev-url", Database: devDatabase}
	}
	return ErrServerDevDatabase
}

// declaresSeveralDatabases reports a declarative document that declares more
// than one database. It reads the files, which needs no dev database. A
// document that does not read answers false, and the refusal is
// [ErrServerDevDatabase] either way.
func declaresSeveralDatabases(ctx context.Context, dialect string, desired atlassource.Set, hcl hclext.Set) bool {
	if !desired.DeclarativeLocalFiles() {
		return false
	}
	// The load only counts the databases the files name, which no owner's
	// claim changes, so it selects no YAML owner. An HCL document's owner
	// blocks are read, so a document that carries one is counted as before.
	schema, err := schemafile.LoadSources(ctx, desired.SchemaFileSources(), schemafile.Options{Dialect: dialect, YAML: yamlext.None(), SQL: sqlext.None(), HCL: hcl})
	return err == nil && len(schema.Schemas) > 1
}

// devDatabaseBesideServer reports a dev URL that names a database beside a
// connection to a whole MySQL or MariaDB server, and the database it names,
// empty when the URL is not a MySQL-family one.
func devDatabaseBesideServer(info catalog.ServerInfo, devURL string) (string, bool) {
	if strings.TrimSpace(devURL) == "" || !info.WholeServer || isDevServer(devURL) {
		return "", false
	}
	parsed, err := atlasurl.ParseMySQLURL(strings.TrimSpace(devURL))
	if err != nil {
		return "", true
	}
	return parsed.Database(), true
}

// refuseSQLBesideOneDatabaseOnDevServer refuses SQL beside a target naming one
// database, on a whole dev server. The pinned community binary v1.3.0 runs the
// SQL on the dev server as a server and refuses the pair with `cannot diff a
// database connection with a schema "app"`, measured on MySQL 8.4.11 and
// MariaDB 11.8.9 with `schema apply -u mysql://…/app --to realm.sql --dev-url
// <dev server>`; a document declaring one database is taken and rehearsed in a
// database of the target's name on the dev server.
func refuseSQLBesideOneDatabaseOnDevServer(info catalog.ServerInfo, devURL string, desired atlassource.Set) error {
	if !isDevServer(devURL) || info.WholeServer || !runsSQL(desired) {
		return nil
	}
	return &ServerScopeMismatchError{Database: info.Schema, DatabaseIsCurrent: true}
}

// isDevServer reports whether devURL is a whole dev Server: a MySQL-family URL
// naming no database, written out or as a docker URL whose server the command
// starts. A docker URL names a server on an engine whose URL selects a
// database as its schema, as the MySQL family's descriptors state.
//
// A `docker+mysql://_/mysql:8.4.11` URL names no database, and the pinned
// community binary v1.3.0 plans a whole server beside it: measured, `schema
// apply -u <server> --dev-url docker+mysql://_/mysql:8.4.11 --dry-run` prints
// the realm's plan and exits 0. Read as a database, it was refused as a dev
// database beside a whole server. A `docker://mysql/<tag>` URL always names a
// database, `dev` when it names none; see [devdocker.DefaultDatabase].
//
// The docker URL is read as written, as [devdocker.IsURL] reads it.
func isDevServer(devURL string) bool {
	if devdocker.IsURL(devURL) {
		spec, err := devdocker.Parse(devURL)
		return err == nil && spec.Database == "" &&
			schemacompare.Descriptor(spec.Dialect).Schemas.Selection == descriptor.SchemaSelectionDatabase
	}
	parsed, err := atlasurl.ParseMySQLURL(strings.TrimSpace(devURL))
	return err == nil && parsed.Database() == ""
}

// devServerSidesOf classifies a comparison's sources for [schemacompare.ScopeOnDevServer].
func devServerSidesOf(devURL string, from, to atlassource.Set) schemacompare.DevServerSides {
	return schemacompare.DevServerSides{Server: isDevServer(devURL), FromRunsSQL: runsSQL(from), ToRunsSQL: runsSQL(to)}
}

// runsSQL reports a source that is SQL a dev database runs: a migration
// directory, or schema files that are not all declarative documents.
func runsSQL(set atlassource.Set) bool {
	return set.Kind == atlassource.KindMigrationDir || (set.Kind == atlassource.KindLocalFile && !set.DeclarativeLocalFiles())
}
