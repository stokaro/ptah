package schemacompare

import (
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/schemastate"
)

// RefuseServerScopeMismatch answers a [ServerScopeMismatchError] when the
// connection info reads and the desired state disagree about whether they are
// a whole server; see RefuseMismatchedSides.
func RefuseServerScopeMismatch(current catalog.ServerInfo, desired schemastate.State) error {
	return RefuseMismatchedSides(ConnectionSide(current), StateSide(desired))
}

// ServerScopeMismatchError refuses a comparison of a whole MySQL or MariaDB
// server with one database. Read as a server, the database would be the only
// one the desired state declares, and every other database would be dropped;
// the pinned community binary v1.3.0 refuses the pair on `schema diff` and
// `schema apply`, in either order, measured on MySQL 8.4.11. The message is
// the binary's.
type ServerScopeMismatchError struct {
	// Database is the database the other side names.
	Database string
	// DatabaseIsCurrent reports that the current side, --from or --url, names
	// the database and the desired side is the server.
	DatabaseIsCurrent bool
}

// Error implements error.
func (e *ServerScopeMismatchError) Error() string {
	if e.DatabaseIsCurrent {
		return fmt.Sprintf("cannot diff a database connection with a schema %q", e.Database)
	}
	return fmt.Sprintf("cannot diff a schema %q with a database connection", e.Database)
}

// RefuseMismatchedSides answers a [ServerScopeMismatchError] when one of
// the two database reads is a whole server and the other is one database. A
// side that is not a database read, such as a schema file, is not compared by
// scope.
func RefuseMismatchedSides(current, desired ServerScopeSide) error {
	if !current.database || !desired.database || current.wholeServer == desired.wholeServer {
		return nil
	}
	if current.wholeServer {
		return &ServerScopeMismatchError{Database: desired.name}
	}
	return &ServerScopeMismatchError{Database: current.name, DatabaseIsCurrent: true}
}

// ServerScopeSide is one side of a comparison, as the scope rule reads it.
type ServerScopeSide struct {
	// database reports a side read from a database.
	database bool
	// wholeServer reports a whole MySQL or MariaDB server.
	wholeServer bool
	// name is the database a read of one database selected.
	name string
}

// ConnectionSide is the side a connection reads.
func ConnectionSide(info catalog.ServerInfo) ServerScopeSide {
	return ServerScopeSide{database: true, wholeServer: info.WholeServer, name: info.Schema}
}

// StateSide is the side a resolved desired or current state reads.
func StateSide(state schemastate.State) ServerScopeSide {
	return ServerScopeSide{
		database:    state.Kind == schemastate.KindDatabase,
		wholeServer: state.WholeServer,
		name:        state.DefaultSchema,
	}
}

// DevServerSides is what [ScopeOnDevServer] needs to know about a comparison
// beyond its two resolved states.
type DevServerSides struct {
	// server reports that --dev-url is a whole dev server.
	Server bool
	// FromRunsSQL and ToRunsSQL report a side that is SQL the dev server has
	// to run: a SQL schema file or a migration directory.
	FromRunsSQL, ToRunsSQL bool
}

// ScopeOnDevServer reads the sides of a comparison beside a whole dev server.
//
// Beside a dev server, a schema file declares databases, as `schema` blocks
// and CREATE DATABASE, and a migration directory replays as a Server: every
// side that is not a database is a whole server. A database side keeps the
// scope its URL gives it. The pinned community binary v1.3.0 compares them
// that way, measured on MySQL 8.4.11 and MariaDB 11.8.9: `schema diff --from
// <server> --to realm.hcl --dev-url <dev server>` plans CREATE DATABASE and
// the tables (stokaro/ptah#3885).
//
// A database URL naming one database beside such a side is refused unless the
// side is a declarative document declaring at most one database, which the
// binary compares with the one database. Measured, the binary refuses a SQL
// file or a migration directory there with the sentence
// [ServerScopeMismatchError] gives, whether it declares one database or
// several. It diffs a document declaring several, and its plan reaches
// databases the one-database side never read: with `more` holding a table,
// `--from mysql://…/app --to realm.hcl` plans CREATE DATABASE more, which the
// server answers with ERROR 1007, and the reverse plans DROP DATABASE more.
// That pair is refused with the binary's `schema apply` sentence for it.
func ScopeOnDevServer(from, to schemastate.State, sides DevServerSides) (scopedFrom, scopedTo schemastate.State, err error) {
	if !sides.Server {
		return from, to, nil
	}
	from.WholeServer = from.WholeServer || from.Kind != schemastate.KindDatabase
	to.WholeServer = to.WholeServer || to.Kind != schemastate.KindDatabase
	switch {
	case oneDatabase(from) && to.Kind != schemastate.KindDatabase:
		if sides.ToRunsSQL {
			return schemastate.State{}, schemastate.State{}, &ServerScopeMismatchError{
				Database: from.DefaultSchema, DatabaseIsCurrent: true,
			}
		}
		to, err = documentBesideDatabase(to, from, "--from")
	case oneDatabase(to) && from.Kind != schemastate.KindDatabase:
		if sides.FromRunsSQL {
			return schemastate.State{}, schemastate.State{}, &ServerScopeMismatchError{Database: to.DefaultSchema}
		}
		from, err = documentBesideDatabase(from, to, "--to")
	}
	if err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	return from, to, nil
}

// oneDatabase reports a database side limited to one database.
func oneDatabase(state schemastate.State) bool {
	return state.Kind == schemastate.KindDatabase && !state.WholeServer
}

// documentBesideDatabase narrows a declarative document compared with one
// database to that database's scope, or refuses it when it declares more than
// one.
func documentBesideDatabase(document, database schemastate.State, flag string) (schemastate.State, error) {
	if document.Schema != nil && len(document.Schema.Schemas) > 1 {
		return schemastate.State{}, &OneDatabaseBesideDocumentError{Flag: flag, Database: database.DefaultSchema}
	}
	document.WholeServer = false
	return document, nil
}

// OneDatabaseBesideDocumentError refuses a database URL naming one database
// beside a declarative document that declares several, on a dev server; see
// ScopeOnDevServer.
type OneDatabaseBesideDocumentError struct {
	// Flag is the flag whose URL names the one database.
	Flag string
	// Database is the database that URL names.
	Database string
}

// Error implements error.
func (e *OneDatabaseBesideDocumentError) Error() string {
	return fmt.Sprintf("cannot use HCL with more than 1 schema when %s is limited to schema %q", e.Flag, e.Database)
}
