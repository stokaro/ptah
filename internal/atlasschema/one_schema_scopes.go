package atlasschema

import (
	"ptah.run/catalog"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemacompare"
)

// PlaceInCurrentScope returns desired with the schema it was read at named as
// the one schema a run over current is about, when both were read at one
// schema each and the two schemas differ. Every other desired state comes back
// as it is.
//
// Each side's objects are read unqualified on a PostgreSQL-family server, so
// the comparison pairs what the two scopes hold. What still names a scope
// there is the schema's own entry, the grants on it, the default privileges in
// it and the extensions installed in it. SQL Server's read names the schema on
// each object as well. Kept, those names widen the read of the current side to
// a schema that neither URL selects there, and a schema of that name loses
// every object the desired side does not hold: with `--url ...?search_path=a` and
// `--to ...?search_path=b`, the target's own "b"."orders" is dropped with its
// rows. They also plan CREATE SCHEMA "b", and a GRANT on "b" beside a REVOKE
// on "a" for a privilege both sides hold. The community binary compares the
// two as one schema, whatever their names (stokaro/ptah#6565).
//
// A side read across the realm or the whole server names every schema it
// holds, and keeps them. So does a desired state read at the schemas the run
// named: an object it holds without a schema is in the schema it was read from,
// and is named there. Paired with the scope of the current side instead, the
// orders of a `--to ...?search_path=b` under `--schemas b` stands for
// "a"."orders", and the plan drops "b"."orders" of two equal databases.
func PlaceInCurrentScope(current catalog.ServerInfo, desired atlassource.State) (atlassource.State, error) {
	return schemacompare.PlaceInScope(OneCurrentSchema(current), desired, current.Dialect)
}

// OneCurrentSchema is the one schema a run over current is about, and empty
// where current is read across the realm or the whole server.
func OneCurrentSchema(current catalog.ServerInfo) string {
	if schemacompare.ConnectionIsRealmScoped(current) || current.WholeServer {
		return ""
	}
	return current.Schema
}
