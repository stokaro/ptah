package schemacompare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
)

// SchemaScopeNamesDatabase reports whether a connection's schema scope names a
// whole database rather than a namespace inside the connected one: whether the
// dialect's descriptor states SchemaIsDatabase.
//
// This is the difference that makes stokaro/ptah#1240 a MySQL defect. Measured
// on 2026-08-07 against a live MySQL 9.7 and a live PostgreSQL 17, one apply
// each from a freshly created target/dev pair:
//
//   - MySQL: the plan reads CREATE TABLE `target`.`users`; rehearsing it on the
//     dev connection created `users` in the TARGET database and left the dev
//     database empty.
//   - PostgreSQL: the plan reads CREATE TABLE "public"."users"; rehearsing it on
//     the dev connection created `public.users` in the DEV database. The same
//     qualified-plan-against-dev shape is present, and it is contained, because
//     a PostgreSQL schema cannot name anything outside the connected database.
func SchemaScopeNamesDatabase(dialect string) bool {
	return Descriptor(dialect).SchemaIsDatabase
}

// RebindDatabase is state, a schema read through source, with the grants a
// one-database read records in source's database moved to destination's,
// where a schema is a database and the two connections select databases of
// different names. A dev database rehearses a target's schema with it, and the
// drift check compares a shadow database's replay with the target with it.
//
// A one-database read names a table, a view, a routine and a sequence of its
// database without a schema, and a view body reads that database's relations
// unqualified, so these objects are the same objects whichever database the
// read selected. A grant is not: it names its object by the database and the
// object, so `GRANT SELECT ON t` replayed in `app_shadow` reads as a grant on
// `app_shadow`.`t`, and it is the target's grant on `app`.`t`. A grant on the
// whole database names that database as its object, so `GRANT SELECT ON *`
// replayed there reads as a grant on `app_shadow`.*, and it is the target's
// grant on `app`.*. Left unqualified, a ClickHouse table grant is refused,
// since a ClickHouse grant always names its database, and a MySQL one is
// reported under another name than the target's own grants. A name compares
// exactly: on a server that keeps the case of a database name, `APP_SHADOW` is
// another database than `app_shadow`. state is not modified.
func RebindDatabase(state *catalog.Database, source, destination catalog.ServerInfo) *catalog.Database {
	from, to := source.Schema, destination.Schema
	if state == nil || !SchemaScopeNamesDatabase(destination.Dialect) || from == "" || to == "" || from == to {
		return state
	}
	moved := *state
	moved.Grants = slices.Clone(state.Grants)
	for i := range moved.Grants {
		grant := &moved.Grants[i]
		switch {
		case strings.EqualFold(grant.ObjectType, "SCHEMA"):
			if grant.ObjectName == from {
				grant.ObjectName = to
			}
		case grant.Schema == from:
			grant.Schema = to
		}
	}
	return &moved
}
