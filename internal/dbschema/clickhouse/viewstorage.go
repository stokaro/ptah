package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chviewstorage"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/lexer"
)

// viewStorages reads the storage of each materialized view of database
// dbName the read returns. statements holds each view's create_table_query,
// in the same order. The
// first result holds, for each view, the table a TO clause sends its rows to,
// and nil for a view stored the way Ptah creates one, `ENGINE = MergeTree
// ORDER BY tuple()`; the second records each view stored any other way.
//
// Ptah's model of a view's own storage is that one clause: the renderer
// creates every view without a target with it, and a description of a read
// writes it too. Without the limit, a view the server stores with
// `ENGINE = MergeTree ORDER BY c` reads back as `ORDER BY tuple()`, and a
// comparison against that description reports the database synchronized, so
// the real storage is lost without a word. Each such view is an
// unrepresentable subject of [chschema.ViewStorageKind], and the reason names
// the clause the server stores. A target is modeled: a description writes it
// back, and a comparison compares it.
//
// The clause comes from create_table_query, the one column that holds it:
// system.tables reports both forms with engine MaterializedView and the same
// as_select. Measured on 24.10 and 26.9, the stored statement writes the
// storage after the column list and before an optional DEFINER, SQL SECURITY
// and COMMENT, and the server adds `SETTINGS index_granularity = 8192` to an
// engine that states no settings, so that setting alone is still Ptah's
// storage. Measured on 26.11, CREATE MATERIALIZED VIEW mv TO dst AS SELECT id
// FROM src is stored as `CREATE MATERIALIZED VIEW db.mv TO db.dst (`id`
// Int32) AS SELECT id FROM db.src`: the target qualified by its database,
// which the read leaves out when it is the view's own.
func viewStorages(dbName string, views []catalog.MaterializedView, statements []string) ([]*chschema.ObservedViewStorage, []schemaext.SubjectCoverage) {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	targets := make([]*chschema.ObservedViewStorage, len(views))
	var limits []schemaext.SubjectCoverage
	for i, view := range views {
		target, reason, described := viewStorageReason(statements[i], dbName)
		if described {
			targets[i] = target
			continue
		}
		limits = append(limits, schemaext.SubjectCoverage{
			Kind: chschema.ViewStorageKind, Subject: identities.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: reason},
		})
	}
	return targets, limits
}

// viewStorageReason reads the storage of a stored CREATE MATERIALIZED VIEW of
// a view in database viewSchema: the table it sends its rows to, nil for a view that
// keeps them the way Ptah creates a view, and otherwise why the read cannot
// describe its storage.
func viewStorageReason(statement, viewSchema string) (*chschema.ObservedViewStorage, string, bool) {
	clause, engine := storedViewStorage(statement)
	switch {
	case clause == "":
		return nil, "the storage clause of the stored CREATE statement could not be read", false
	case !engine:
		target, ok := storedViewTarget(strings.TrimPrefix(clause, "TO "), viewSchema)
		if !ok {
			return nil, fmt.Sprintf("the target of %s could not be read", clause), false
		}
		return &chschema.ObservedViewStorage{ViewTarget: target}, "", true
	case defaultViewStorage(strings.TrimSpace(strings.TrimPrefix(clause, "ENGINE ="))):
		return nil, "", true
	default:
		return nil, fmt.Sprintf("the view stores its rows with %s, which Ptah does not model", clause), false
	}
}

// storedViewTarget reads the table a stored TO clause names, `table` or
// `database.table`, each part bare or quoted. A database equal to viewSchema
// is left out.
func storedViewTarget(text, viewSchema string) (chschema.ViewTarget, bool) {
	var parts []string
	for i, token := range engineFullTokens(text) {
		switch {
		case i%2 == 1 && token.MatchOperatorValue("."):
		case i%2 == 0 && (token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)):
			part := token.Value
			if unquoted, ok := chcolumn.UnquoteIdentifier(part); ok {
				part = unquoted
			}
			parts = append(parts, part)
		default:
			return chschema.ViewTarget{}, false
		}
	}
	var target chschema.ViewTarget
	switch len(parts) {
	case 1:
		target = chschema.ViewTarget{Table: parts[0]}
	case 2:
		target = chschema.ViewTarget{Schema: parts[0], Table: parts[1]}
	default:
		return chschema.ViewTarget{}, false
	}
	if target.Schema == viewSchema {
		target.Schema = ""
	}
	return target, chschema.ValidateViewTarget(&target) == nil
}

// storedViewStorage returns the storage clause of a stored CREATE MATERIALIZED
// VIEW, `ENGINE = <engine and its clauses>` or `TO <table>`, and whether it is
// an engine. It returns an empty clause when the statement has neither before
// the AS that begins the query.
func storedViewStorage(statement string) (string, bool) {
	tokens := engineFullTokens(statement)
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"):
			return "", false
		case innerUUIDClause(tokens, i):
			// TO INNER UUID names the storage's UUID and is not a target.
		case token.MatchIdentifierValue("TO") && i+1 < len(tokens):
			return "TO " + strings.TrimSpace(statement[tokens[i+1].Start:tokens[viewClauseEnd(tokens, i+1, true)].Start]), false
		case token.MatchIdentifierValue("ENGINE") && i+2 < len(tokens) && tokens[i+1].MatchOperatorValue("="):
			return "ENGINE = " + strings.TrimSpace(statement[tokens[i+2].Start:tokens[viewClauseEnd(tokens, i+2, false)].Start]), true
		}
	}
	return "", false
}

// objectNamePart reports whether tokens[i] is part of an object's name rather
// than a keyword: a part of a qualified name, or the name a statement gives
// right after VIEW. The server stores a view or database named to without
// quotes on 24.10 and 26.11, and one named as on 24.10:
// `CREATE MATERIALIZED VIEW db.to (...) ENGINE = ...` and
// `CREATE MATERIALIZED VIEW to.mv (...) ENGINE = ...`. A keyword match alone
// reads that name as the TO of the storage clause, and the cleanup then
// treats a view that owns storage as a view with a target.
func objectNamePart(tokens []lexer.Token, i int) bool {
	return i > 0 && (tokens[i-1].MatchOperatorValue(".") || tokens[i-1].MatchIdentifierValue("VIEW")) ||
		i+1 < len(tokens) && tokens[i+1].MatchOperatorValue(".")
}

// viewClauseEnd returns the index of the first token after a storage clause
// that begins at start: the AS before the query, or a DEFINER, SQL SECURITY or
// COMMENT clause, outside parentheses. A TO target also ends at the column
// list the server writes after it. A statement with none of them has no query,
// which a stored view always has, so the scan stops at the last token.
func viewClauseEnd(tokens []lexer.Token, start int, target bool) int {
	depth := 0
	for i := start; i < len(tokens); i++ {
		token := tokens[i]
		next := func(match func(lexer.Token) bool) bool { return i+1 < len(tokens) && match(tokens[i+1]) }
		switch {
		case depth == 0 && target && token.MatchOperatorValue("("):
			return i
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"),
			token.MatchIdentifierValue("DEFINER") && next(func(t lexer.Token) bool { return t.MatchOperatorValue("=") }),
			token.MatchIdentifierValue("SQL") && next(func(t lexer.Token) bool { return t.MatchIdentifierValue("SECURITY") }),
			token.MatchIdentifierValue("COMMENT") && next(func(t lexer.Token) bool { return t.Type == lexer.TokenString }):
			return i
		}
	}
	return len(tokens) - 1
}

// defaultViewStorage reports whether an engine and its clauses are the
// storage Ptah creates a view with: MergeTree sorted by tuple(), with no other
// clause and no setting but the index_granularity = 8192 the server adds.
func defaultViewStorage(engine string) bool {
	clauses := parseEngineFull(engine)
	return slices.Equal(tokenValues(clauses.Engine), []string{"MergeTree"}) &&
		slices.Equal(tokenValues(clauses.OrderBy), []string{"tuple", "(", ")"}) &&
		clauses.PartitionBy == "" && clauses.PrimaryKey == "" && clauses.SampleBy == "" && clauses.TTL == "" &&
		(clauses.Settings == "" || slices.Equal(tokenValues(clauses.Settings), []string{"index_granularity", "=", "8192"}))
}

func tokenValues(text string) []string {
	var values []string
	for _, token := range engineFullTokens(text) {
		values = append(values, token.Value)
	}
	return values
}

// innerUUIDClause reports whether tokens[i] begins `TO INNER UUID '<uuid>'`,
// the clause that names the UUID of the table a materialized view keeps its
// rows in. A view is created with it, and the server writes it into the stored
// statement of every view that owns storage in a database that gives tables a
// UUID when the read sets [storageUUIDSettings]. It is part of the storage the
// view owns, not a TO target: the view still states its engine after it.
func innerUUIDClause(tokens []lexer.Token, i int) bool {
	return i+3 < len(tokens) && tokens[i].MatchIdentifierValue("TO") && tokens[i+1].MatchIdentifierValue("INNER") &&
		tokens[i+2].MatchIdentifierValue("UUID") && tokens[i+3].Type == lexer.TokenString &&
		strings.HasPrefix(tokens[i+3].Value, "'")
}

// storedInnerUUID returns the UUID a stored CREATE MATERIALIZED VIEW names in
// its TO INNER UUID clause ([innerUUIDClause]), and "" for a statement without
// one.
func storedInnerUUID(statement string) string {
	tokens := engineFullTokens(statement)
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"):
			return ""
		case innerUUIDClause(tokens, i):
			return strings.Trim(tokens[i+3].Value, "'")
		}
	}
	return ""
}

// viewStorageQuery returns the read of every persistent object of database
// with its UUID, engine and stored statement, and the read's arguments. An
// empty database stands for the connection's current database.
// [readViewStorageObjects] runs it with [storageUUIDSettings].
//
// The clean check of a dev database runs the read before the read of the
// session's settings and the cleanup's listing, so it stays within the limits
// a URL sets to stop one of those: 5 columns, as many as the clean check's own
// listing, and an AST 7 deep. Measured on 24.10 and 26.11, the read with
// is_temporary = 0, and with an if over the argument choosing the current
// database in SQL, takes 6 columns and an AST 12 deep, so
// max_columns_to_read = 5 and max_ast_depth = 10 stopped it first. A
// temporary table is listed under the database "", which no database the
// condition names equals, so the read needs no is_temporary.
func viewStorageQuery(database string) (string, []any) {
	const head = `
	SELECT name, toString(uuid), engine, create_table_query
	FROM system.tables
	WHERE database = `
	if database == "" {
		return head + "currentDatabase()\n\tORDER BY name", nil
	}
	return head + "?\n\tORDER BY name", []any{database}
}

// storageUUIDSettings makes the server write the UUID of a materialized
// view's storage into the view's stored statement. Measured on 24.10 and
// 26.11, a view that owns storage in an Atomic database is stored as
// `CREATE MATERIALIZED VIEW db.mv UUID '<view>' TO INNER UUID '<storage>' (...)
// ENGINE = ...`, and the table that holds its rows reports the UUID
// <storage>, whatever it is called. A view created with TO <table>, every
// view of a database that gives tables no UUID, Ordinary or Memory, and a
// refreshable view, whose refresh exchanges its storage for a new table, are
// stored without the clause.
const storageUUIDSettings = "\n\t" + chviewstorage.Settings

// catalogObject is one row of [viewStorageQuery]. The statement is read for
// every object, and only a materialized view's is parsed.
type catalogObject struct {
	name, uuid, engine, statement string
}

// viewStorageRead is what [readViewStorageObjects] read: the objects of the
// database, and the server's refusal of [storageUUIDSettings], nil where the
// read set it.
type viewStorageRead struct {
	objects []catalogObject
	refused error
}

// readViewStorageObjects reads [viewStorageQuery] through q over database,
// with [storageUUIDSettings]. A session that may not change a setting, at
// readonly = 1 or under a constraint on that one, refuses the clause with code
// 164 or 452; the read then goes without it and records the refusal, and each
// view's storage is named as the server names it when it creates the view
// ([ownedViewStorage]).
func readViewStorageObjects(ctx context.Context, q dbreset.Querier, database string) (viewStorageRead, error) {
	var read viewStorageRead
	query, args := viewStorageQuery(database)
	rows, err := q.QueryContext(ctx, query+storageUUIDSettings, args...)
	if exception, ok := errors.AsType[*clickhousedriver.Exception](err); ok && slices.Contains(settingRefusedCodes, exception.Code) {
		read.refused = err
		rows, err = q.QueryContext(ctx, query, args...)
	}
	if err != nil {
		return viewStorageRead{}, fmt.Errorf("clickhouse: read the storage of materialized views: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var object catalogObject
		if err := rows.Scan(&object.name, &object.uuid, &object.engine, &object.statement); err != nil {
			return viewStorageRead{}, fmt.Errorf("clickhouse: scan the storage of materialized views: %w", err)
		}
		read.objects = append(read.objects, object)
	}
	if err := rows.Err(); err != nil {
		return viewStorageRead{}, fmt.Errorf("clickhouse: iterate the storage of materialized views: %w", err)
	}
	return read, nil
}

// cleanupOwners returns [viewStorageOwners] for a cleanup, which drops what it
// returns, and refuses where the read could not ask the server which table a
// view keeps its rows in. Without [storageUUIDSettings], the storage of a view
// in a database that gives it a UUID is known only by the name the server
// gave it, and a user's table can hold that name after the storage was
// renamed away, so a drop by that name can drop the user's table. A database
// that gives every object the UUID of zeros needs no setting: the server
// itself finds the storage there by its name.
func (r viewStorageRead) cleanupOwners() (map[string]string, error) {
	if views := r.nameOnlyViews(); len(views) > 0 {
		return nil, fmt.Errorf(
			"clickhouse: cannot tell which table holds the rows of materialized view %q: "+
				"the session refused show_table_uuid_in_table_create_query_if_not_nil, "+
				"and a table under the name of the view's storage may be another table: %w",
			views[0], r.refused,
		)
	}
	return viewStorageOwners(r.objects), nil
}

// nameOnlyViews names, in the read's order, each materialized view whose
// storage a read the session refused [storageUUIDSettings] knows only by the
// name the server gave it: a view with a UUID that owns storage. A table
// under that name may be another table, one a user created after RENAME TABLE
// moved the storage away. It is empty for a read the session did not refuse,
// and for a database that gives every object the UUID of zeros, whose storage
// the server finds by name too.
func (r viewStorageRead) nameOnlyViews() []string {
	if r.refused == nil {
		return nil
	}
	var views []string
	for _, object := range r.objects {
		if storage, owns := ownedViewStorage(object); owns && storage.uuid == "" && object.uuid != zeroUUID {
			views = append(views, object.name)
		}
	}
	return views
}

// settingRefusedCodes are the codes a session refuses a query's SETTINGS
// clause with: READONLY and SETTING_CONSTRAINT_VIOLATION.
var settingRefusedCodes = []int32{164, 452}

// viewStorageOwners returns, for each table of objects that holds the rows of
// a materialized view of objects, the name of that view. The reader leaves
// these tables out of what it describes, and the cleanup drops each before
// its view and with it.
//
// A table is a view's storage only where the server says so
// ([ownedViewStorage]): by its UUID where the view's statement names one, and
// by the name the server gives the storage otherwise. A name alone is not
// evidence where a UUID is: measured on 24.10 and 26.11, RENAME TABLE moves a
// view's storage to another name with its UUID, the view keeps writing into
// it, and a user's table can then take the name the storage had. A view
// created with TO <table> owns no storage, whatever its target is called.
//
// The table a refresh writes, ".tmp.inner_id.<the view's UUID>", goes with
// its view too, whatever the view's storage ([refreshTablePrefix]). Measured
// on 24.10 under a server value of max_table_size_to_drop = 1, a refresh that
// fails leaves that table holding rows, and DROP VIEW then fails with code
// 359 on it whatever the statement's SETTINGS say; dropped first under them,
// it leaves DROP VIEW to run. 26.11 leaves no such table.
func viewStorageOwners(objects []catalogObject) map[string]string {
	byUUID := make(map[string]string, len(objects))
	names := make(map[string]bool, len(objects))
	for _, object := range objects {
		names[object.name] = true
		if object.uuid != zeroUUID {
			byUUID[object.uuid] = object.name
		}
	}
	owners := make(map[string]string)
	for _, object := range objects {
		if refresh := refreshTablePrefix + object.uuid; object.engine == "MaterializedView" && object.uuid != zeroUUID && names[refresh] {
			owners[refresh] = object.name
		}
		storage, owns := ownedViewStorage(object)
		switch {
		case !owns:
		case storage.uuid != "":
			if name, found := byUUID[storage.uuid]; found {
				owners[name] = object.name
			}
		case names[storage.name]:
			owners[storage.name] = object.name
		}
	}
	return owners
}

// viewStorage identifies the table a materialized view keeps its rows in: by
// its UUID, or where the view's statement names none, by its name.
type viewStorage struct {
	uuid, name string
}

// ownedViewStorage identifies the storage a materialized view owns, and
// reports false for every other object and for a view that owns none.
//
// A view owns storage only when its stored statement carries a storage
// engine rather than a TO target. Measured on 26.11 and 24.10, the server
// stores a view created with ENGINE, and one created with TO INNER UUID, with
// `ENGINE = ...` and no TO target, and a view created with TO <table> with
// that TO, whatever the target is called.
//
// The storage is the table whose UUID the statement's TO INNER UUID names
// ([storageUUIDSettings]). A view whose statement names none keeps its rows in
// the table the server names after it: measured on both lines,
// ".inner.<the view's name>" in a database that gives the view the UUID of
// zeros, Ordinary and Memory alike, and ".inner_id.<the view's UUID>" in one
// that gives it a UUID, for a refreshable view and where the read could not
// set [storageUUIDSettings].
func ownedViewStorage(object catalogObject) (viewStorage, bool) {
	if object.engine != "MaterializedView" {
		return viewStorage{}, false
	}
	if _, engine := storedViewStorage(object.statement); !engine {
		return viewStorage{}, false
	}
	switch inner := storedInnerUUID(object.statement); {
	case inner != "":
		return viewStorage{uuid: inner}, true
	case object.uuid == zeroUUID:
		return viewStorage{name: ordinaryStoragePrefix + object.name}, true
	default:
		return viewStorage{name: innerStoragePrefix + object.uuid}, true
	}
}

// formerStorageTables returns, for each table of objects that holds the name
// the server gave a materialized view's storage, ".inner_id.<the view's
// UUID>", while that storage is not in objects, the name of the view. The
// table is not the view's storage: the view's statement names the storage by
// a UUID no object of objects has.
//
// Measured on 24.10, after RENAME TABLE moves a view's storage to another
// database and a table takes the storage's former name, DROP VIEW drops that
// table, under the server's max_table_size_to_drop whatever the statement's
// SETTINGS say, and leaves the storage; 26.11 drops only the view. With the
// table dropped first, DROP VIEW drops only the view on both lines. So the
// cleanup drops such a table first ([storagePriority]) where it drops it, and
// a selection that keeps it cannot drop the view
// ([Writer.CleanupCollateral]). A view whose storage is in objects, under any
// name, is left out: the cleanup drops that storage first, and DROP VIEW then
// leaves the table on both lines. So is a view known only by the name of its
// storage ([ownedViewStorage]), whose storage that table is.
func formerStorageTables(objects []catalogObject) map[string]string {
	uuids := make(map[string]bool, len(objects))
	names := make(map[string]bool, len(objects))
	for _, object := range objects {
		uuids[object.uuid] = true
		names[object.name] = true
	}
	tables := make(map[string]string)
	for _, object := range objects {
		storage, owns := ownedViewStorage(object)
		former := innerStoragePrefix + object.uuid
		if owns && storage.uuid != "" && !uuids[storage.uuid] && names[former] {
			tables[former] = object.name
		}
	}
	return tables
}
