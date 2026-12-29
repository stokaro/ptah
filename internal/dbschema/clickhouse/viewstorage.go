package clickhouse

import (
	"cmp"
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
	"ptah.run/internal/chengine"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/chviewstorage"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/lexer"
)

// viewStorages reads the storage of each materialized view of database
// dbName the read returns. stored holds each view's statement and query, in the
// same order. The first result holds, for each view, the table a TO clause
// sends its rows to or the storage of the view's own table, and nil for a view
// with the storage Ptah creates one with when nothing states another,
// `ENGINE = MergeTree ORDER BY tuple()`; the second records each view whose
// storage the read cannot describe, as an unrepresentable subject of
// [chschema.ViewStorageKind].
//
// The form comes from create_table_query, the one column that holds it:
// system.tables reports every form with engine MaterializedView and the same
// as_select. Measured on 24.10 and 26.9, the stored statement writes the
// storage after the column list and before an optional DEFINER, SQL SECURITY
// and COMMENT, and the server adds `SETTINGS index_granularity = 8192` to an
// engine that states no settings, so that setting alone is still the default
// storage. Measured on 26.11, CREATE MATERIALIZED VIEW mv TO
// dst AS SELECT id FROM src is stored as `CREATE MATERIALIZED VIEW db.mv TO
// db.dst (`id` Int32) AS SELECT id FROM db.src`: the target qualified by its
// database, which the read leaves out when it is the view's own.
//
// The clauses of a view that states an engine come from the statement of the
// table that holds its rows, which is the storage as it is now. Measured on
// 24.10 and 26.12, the server writes the clause there as it wrote it in the
// view's statement, and `ALTER TABLE ... MODIFY TTL` and `MODIFY SETTING` on
// that table, which it accepts there and refuses on the view, change the
// table's statement and leave the view's as it was.
//
// The storage of a Replicated engine also records the server's replica
// defaults for the inner table, as a table's observation does, so a declaration
// of the bare engine compares equal. Measured on 24.10 and 26.12 with Keeper,
// the stored statement holds the path and the replica name whether or not the
// author wrote them, with {database} and {table} filled in from the inner
// table. tables names that table for each view.
func (r *Reader) viewStorages(ctx context.Context, dbName string, views []catalog.MaterializedView, stored []storedView, tables viewTables, server serverDefaults) ([]*chschema.ObservedViewStorage, []schemaext.SubjectCoverage, error) {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	storages := make([]*chschema.ObservedViewStorage, len(views))
	var limits []schemaext.SubjectCoverage
	for i, view := range views {
		storage, reason := readViewStorage(stored[i].statement, tables.rows[view.Name], dbName)
		if reason == "" {
			var err error
			if storage, err = r.withColumns(ctx, storage, stored[i], tables.rows[view.Name], view.Name); err != nil {
				return nil, nil, fmt.Errorf("materialized view %q: %w", view.Name, err)
			}
		}
		if reason != "" {
			limits = append(limits, schemaext.SubjectCoverage{
				Kind: chschema.ViewStorageKind, Subject: identities.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name),
				Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: reason},
			})
			continue
		}
		if storage != nil && storage.Inner != nil && replicatedMergeTree(storage.Inner.Engine) {
			defaults, err := server.replicas()
			if err != nil {
				return nil, nil, fmt.Errorf("materialized view %q: read the server's default_replica_path and default_replica_name: %w", view.Name, err)
			}
			storage.ReplicaDefaults = tableName{database: dbName, table: tables.created[view.Name]}.expand(defaults)
		}
		storages[i] = storage
	}
	return storages, limits, nil
}

// storedView is what the server stores of a materialized view: its CREATE
// statement, and its query as the server qualified it.
type storedView struct {
	statement, query string
}

// withColumns returns the storage of a view with the column list of the table
// that holds its rows, and with that list as part of the clause that creates the
// view unless the query gives the same columns. storage is what
// [readViewStorage] read, and rows is the statement of the table, which is empty
// where the read did not find it; the list is then the one in the view's
// statement. A view with a TO target is returned as it is, and so is a view with
// [chschema.DefaultInnerStorage], for which storage is nil, whose query gives
// its columns.
//
// The server writes a column list into every stored statement, whether or not
// the author did. A description that leaves the list out creates the view with
// the columns its query gives, so it has to carry the list where the two
// differ, or the view stores different rows: under AggregatingMergeTree, a
// column stated as SimpleAggregateFunction(max, DateTime) keeps the maximum of
// the merged rows, and the DateTime that max(d) gives keeps the value of one of
// them. A codec, a default, a skipping index and a TTL are stated in the list
// alone too. The two also differ after a change of a table the query reads,
// which changes what the query gives and leaves the view's columns as they are,
// and after an ALTER of the table that holds the rows. Measured on 24.10, 26.3
// and 26.12, such an ALTER can add, drop and change a column, the view's
// statement stays as it was, and an insert fills the columns the table has.
//
// A description with the list creates the view whatever the query gives, so a
// server that does not say what the query gives leaves the list in it, and its
// exception is recorded. Any other failure is an error.
func (r *Reader) withColumns(ctx context.Context, storage *chschema.ObservedViewStorage, view storedView, rows, name string) (*chschema.ObservedViewStorage, error) {
	if storage != nil && storage.Inner == nil {
		return storage, nil
	}
	list := cmp.Or(storedColumns(rows), storedColumns(view.statement))
	given, unread, err := r.givenColumns(ctx, view.query)
	if err != nil {
		return nil, fmt.Errorf("read the columns the query gives: %w", err)
	}
	refused := unread != ""
	// A refreshable view can read itself once it exists. Re-creating it
	// without the list would require resolving that query before it exists.
	repeated := list == "" || !refused && !readsView(view.query, name) && slices.EqualFunc(columnElements(list), given, slices.Equal[[]string])
	if storage == nil && repeated {
		return nil, nil
	}
	if storage == nil {
		storage = &chschema.ObservedViewStorage{Inner: new(chschema.DefaultInnerStorage())}
	}
	storage.StoredColumns = list
	if !repeated {
		storage.Inner.Columns = list
	}
	storage.ColumnsUnread = unread
	return storage, nil
}

// givenColumns is [Reader.queryColumns] for the query of a stored view. unread
// says why the server did not say which columns the query gives, and is empty
// where it did. A query with a password the server hides is not asked about:
// the server would open a connection with the mark in its place.
func (r *Reader) givenColumns(ctx context.Context, query string) (given [][]string, unread string, err error) {
	query, askable := chsecret.WithStandIns(query)
	if !askable {
		return nil, "the query holds a credential that the server hides", nil
	}
	given, err = r.queryColumns(ctx, query)
	if exception, refused := errors.AsType[*clickhousedriver.Exception](err); refused {
		return nil, cmp.Or(strings.ToValidUTF8(exception.Message, "\uFFFD"), "the server refused to describe the query"), nil
	}
	return given, "", err
}

// queryColumns returns the name and the type of each column a query gives, as
// [columnElements] returns the elements of a column list.
//
// The query is asked about as a view, which is how the server took the columns
// of the materialized view from it. Measured on 24.10, 26.3 and 26.12, the
// types are the ones the server stored, and a scalar subquery is not run.
// DESCRIBE of the query as a subquery runs it, over every row it reads, and on
// 24.10 gives Nullable(UInt64) for `(SELECT max(id) FROM src)`, which a view
// stores as UInt64.
//
// A recursive query is the exception. For the column k of `WITH RECURSIVE t AS
// (SELECT 1 AS k UNION ALL SELECT k + 1 FROM t WHERE k < 5)`, 24.10 and 26.3
// store UInt16 and answer UInt8, here and in a SELECT, so the read takes such a
// view for one with a list. 26.12 stores and answers UInt64.
func (r *Reader) queryColumns(ctx context.Context, query string) ([][]string, error) {
	rows, err := r.db.QueryContext(ctx, "DESCRIBE TABLE view("+query+"\n)"+analyzerSetting(query))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	// A session with describe_include_subcolumns gets a row for each part of a
	// column too.
	subcolumn := slices.Index(names, "is_subcolumn")
	// The name and the type come first, and the rest differs by release.
	values := make([]string, max(len(names), 2))
	targets := make([]any, len(names))
	for i := range targets {
		targets[i] = &values[i]
	}
	var columns [][]string
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		if subcolumn >= 0 && values[subcolumn] != "0" {
			continue
		}
		columns = append(columns, append([]string{values[0]}, columnTokens(chengine.Tokens(values[1]))...))
	}
	return columns, rows.Err()
}

// analyzerSetting returns the SETTINGS clause that asks about query with the
// analyzer query selects, and "" for one that selects none. 24.10 and 26.3
// refuse a statement whose subquery changes the setting, with INCORRECT_QUERY,
// unless the statement states it too. No other setting is repeated: a session
// with readonly = 1 may read a query that states one, and may not state it.
func analyzerSetting(query string) string {
	tokens := chengine.Tokens(query)
	for i := range len(tokens) - 2 {
		named := tokens[i].MatchIdentifierValue("allow_experimental_analyzer") || tokens[i].MatchIdentifierValue("enable_analyzer")
		if named && i > 0 && (tokens[i-1].MatchIdentifierValue("SETTINGS") || tokens[i-1].MatchOperatorValue(",")) && tokens[i+1].MatchOperatorValue("=") {
			return " SETTINGS " + tokens[i].Value + " = " + tokens[i+2].Value
		}
	}
	return ""
}

// storedColumns returns the column list a stored statement states in front of
// its engine, without its parentheses, and "" for a statement without one.
func storedColumns(statement string) string {
	tokens := chengine.Tokens(statement)
	depth, open := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			if depth == 0 {
				open = token.End
			}
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && i > 0 && tokens[i-1].MatchOperatorValue(")") && token.MatchIdentifierValue("ENGINE"):
			return strings.TrimSpace(statement[open:tokens[i-1].Start])
		}
	}
	return ""
}

// columnElements splits a column list at the commas outside parentheses. Each
// element is the text of its tokens, which know no spaces and no quotes around
// a name.
func columnElements(list string) [][]string {
	tokens := chengine.Tokens(list)
	var elements [][]string
	depth, first := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		}
		if last := i == len(tokens)-1; last || depth == 0 && tokens[i+1].MatchOperatorValue(",") {
			elements = append(elements, columnTokens(tokens[first:i+1]))
			first = i + 2
		}
	}
	return elements
}

// columnTokens is the text of each token, without the quotes of an identifier.
func columnTokens(tokens []lexer.Token) []string {
	values := make([]string, len(tokens))
	for i, token := range tokens {
		values[i] = token.Value
		if unquoted, ok := chcolumn.UnquoteIdentifier(token.Value); ok {
			values[i] = unquoted
		}
	}
	return values
}

// readViewStorage reads the storage of a view in database viewSchema from its
// stored CREATE MATERIALIZED VIEW, statement, and that of the table that holds
// its rows, rows: the table it sends its rows to or the storage of its own
// table, and nil for [chschema.DefaultInnerStorage]. A reason, which is
// otherwise empty, says why the read cannot describe the storage. rows is empty
// for a table the read did not find, and the view's own statement then says
// what it was created with: the default storage, or one the read cannot vouch
// for.
func readViewStorage(statement, rows, viewSchema string) (*chschema.ObservedViewStorage, string) {
	clause, engine := storedViewStorage(statement)
	if clause == "" {
		return nil, "the storage clause of the stored CREATE statement could not be read"
	}
	if !engine {
		target, ok := storedViewTarget(strings.TrimPrefix(clause, "TO "), viewSchema)
		if !ok {
			return nil, fmt.Sprintf("the target of %s could not be read", clause)
		}
		return &chschema.ObservedViewStorage{ViewTarget: target}, ""
	}
	held, found := storedTableStorage(rows)
	if found {
		clause = held
	}
	clauses := chengine.Stored(strings.TrimPrefix(clause, "ENGINE = "))
	if defaultViewStorage(clauses) {
		return nil, ""
	}
	if !found {
		return nil, fmt.Sprintf("the view was created with %s, and the read did not find the table that holds its rows, whose storage may have changed", clause)
	}
	inner := chschema.InnerStorage{
		Engine: clauses.Engine, OrderBy: clauses.OrderBy, PrimaryKey: clauses.PrimaryKey, PartitionBy: clauses.PartitionBy,
		SampleBy: clauses.SampleBy, TTL: clauses.TTL, Settings: clauses.Settings,
	}
	if inner.PrimaryKey == "" {
		inner.PrimaryKey = inner.OrderBy
	}
	if err := chschema.ValidateInnerStorage(&inner); err != nil {
		return nil, fmt.Sprintf("the storage of %s could not be read: %v", clause, err)
	}
	return &chschema.ObservedViewStorage{Inner: &inner}, ""
}

// storedViewTarget reads the table a stored TO clause names, `table` or
// `database.table`, each part bare or quoted. A database equal to viewSchema
// is left out.
func storedViewTarget(text, viewSchema string) (chschema.ViewTarget, bool) {
	var parts []string
	for i, token := range chengine.Tokens(text) {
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
	tokens := chengine.Tokens(statement)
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

// storedTableStorage returns the storage clause of a stored CREATE TABLE,
// `ENGINE = <engine and its clauses>`, which ends at the table's comment, and
// reports false for a statement without one.
func storedTableStorage(statement string) (string, bool) {
	tokens := chengine.Tokens(statement)
	depth, start := 0, -1
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0:
		case start < 0:
			if token.MatchIdentifierValue("ENGINE") && i+2 < len(tokens) && tokens[i+1].MatchOperatorValue("=") {
				start = tokens[i+2].Start
			}
		case token.MatchIdentifierValue("COMMENT") && i+1 < len(tokens) && tokens[i+1].Type == lexer.TokenString:
			return "ENGINE = " + strings.TrimSpace(statement[start:token.Start]), true
		}
	}
	if start < 0 {
		return "", false
	}
	return "ENGINE = " + strings.TrimSpace(statement[start:]), true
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
// that begins at start: the AS before the query, the security clause
// ([chengine.Security]) or a COMMENT clause, outside parentheses. A TO target
// also ends at the column list the server writes after it. A statement with
// none of them has no query, which a stored view always has, so the scan stops
// at the last token.
func viewClauseEnd(tokens []lexer.Token, start int, target bool) int {
	security := chengine.Security(tokens)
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
		case i == security:
			return i
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"),
			token.MatchIdentifierValue("COMMENT") && next(func(t lexer.Token) bool { return t.Type == lexer.TokenString }):
			return i
		}
	}
	return len(tokens) - 1
}

// defaultViewStorage reports whether an engine and its clauses are
// [chschema.DefaultInnerStorage]: MergeTree sorted by tuple(), with no other
// clause and no setting but the index_granularity = 8192 the server adds.
func defaultViewStorage(clauses chengine.Clauses) bool {
	return slices.Equal(tokenValues(clauses.Engine), []string{"MergeTree"}) &&
		slices.Equal(tokenValues(clauses.OrderBy), []string{"tuple", "(", ")"}) &&
		clauses.PartitionBy == "" && clauses.PrimaryKey == "" && clauses.SampleBy == "" && clauses.TTL == "" &&
		(clauses.Settings == "" || slices.Equal(tokenValues(clauses.Settings), []string{"index_granularity", "=", "8192"}))
}

func tokenValues(text string) []string {
	var values []string
	for _, token := range chengine.Tokens(text) {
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
	tokens := chengine.Tokens(statement)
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
// The tables a refresh writes go with their view too, whatever the view's
// storage ([refreshTablesOf]). Measured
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
		if refresh, writes := refreshTablesOf(object); writes {
			for _, table := range objects {
				if refresh.has(table.name) {
					owners[table.name] = object.name
				}
			}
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

// rowStatements returns, for each materialized view that owns storage, the
// stored statement of the table that holds its rows. A view whose table is not
// among the objects read has no entry.
func (r viewStorageRead) rowStatements() map[string]string {
	byUUID, byName := make(map[string]string, len(r.objects)), make(map[string]string, len(r.objects))
	for _, object := range r.objects {
		byUUID[object.uuid], byName[object.name] = object.statement, object.statement
	}
	statements := make(map[string]string)
	for _, object := range r.objects {
		storage, owns := ownedViewStorage(object)
		if !owns {
			continue
		}
		statement, found := byUUID[storage.uuid]
		if storage.uuid == "" {
			statement, found = byName[storage.name]
		}
		if found {
			statements[object.name] = statement
		}
	}
	return statements
}

// refreshTables names the tables a refresh of a materialized view writes
// before it exchanges the result with the view's target.
type refreshTables struct {
	// written is the table that takes the rows, ".tmp.inner_id.<the view's
	// UUID>".
	written string
	// replacing begins the name of the table the server creates first and
	// renames to written ([chviewstorage.ReplacePrefix]). It is empty where
	// the view's statement does not say which database holds it.
	replacing string
}

// refreshTablesOf returns the tables a refresh of object writes, and reports
// false for an object no refresh writes a table for: one that is no
// materialized view, and a view of a database that gives it no UUID. Both
// servers refuse a refreshable view in an Ordinary database unless it is
// APPEND, and an APPEND refresh inserts into the target directly.
//
// The read and the cleanup both recognize the tables here. A second list would
// leave a table out of the read that the cleanup reports as the user's.
func refreshTablesOf(object catalogObject) (refreshTables, bool) {
	if object.engine != "MaterializedView" || object.uuid == zeroUUID {
		return refreshTables{}, false
	}
	return refreshTablesIn(storedDatabase(object.statement), object.uuid), true
}

// refreshTablesIn returns the tables a refresh of the view with the UUID view
// writes in database, which is empty where the caller does not know it.
func refreshTablesIn(database, view string) refreshTables {
	tables := refreshTables{written: refreshTablePrefix + view}
	if database != "" {
		tables.replacing = chviewstorage.ReplacePrefix(database, tables.written)
	}
	return tables
}

// refreshTableName reports whether name has the form of a table a refresh of
// some view writes.
func refreshTableName(name string) bool {
	return strings.HasPrefix(name, refreshTablePrefix) || strings.HasPrefix(name, chviewstorage.ReplaceTablePrefix)
}

// has reports whether name is a table the refresh writes.
func (t refreshTables) has(name string) bool {
	return name == t.written || t.replacing != "" && strings.HasPrefix(name, t.replacing)
}

// storedDatabase returns the database a stored CREATE MATERIALIZED VIEW names
// its view in. The server writes it into every stored statement.
func storedDatabase(statement string) string {
	tokens := chengine.Tokens(statement)
	view := slices.IndexFunc(tokens, func(token lexer.Token) bool { return token.MatchIdentifierValue("VIEW") })
	if view < 0 || view+2 >= len(tokens) || !tokens[view+2].MatchOperatorValue(".") {
		return ""
	}
	database := tokens[view+1].Value
	if unquoted, ok := chcolumn.UnquoteIdentifier(database); ok {
		return unquoted
	}
	return database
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
	default:
		return viewStorage{name: createdStorage(object)}, true
	}
}

// createdStorage is the name the server gives the table it creates for the
// rows of the materialized view object.
func createdStorage(object catalogObject) string {
	if object.uuid == zeroUUID {
		return ordinaryStoragePrefix + object.name
	}
	return innerStoragePrefix + object.uuid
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

// readsView recognizes a reference in a FROM or JOIN, including a qualified
// relation. A namesake in another database can only retain a redundant list.
func readsView(query, name string) bool {
	tokens := chengine.Tokens(query)
	for i, tok := range tokens {
		if !tok.MatchIdentifierValue("FROM") && !tok.MatchIdentifierValue("JOIN") {
			continue
		}
		at := i + 1
		if at+2 < len(tokens) && tokens[at+1].MatchOperatorValue(".") {
			at += 2
		}
		if at < len(tokens) && columnTokens(tokens[at : at+1])[0] == name {
			return true
		}
	}
	return false
}

// A plain view stores the result types beside its query. Only a DESCRIBE of
// the query itself can tell whether a list changes those types.
func (r *Reader) plainViewColumns(ctx context.Context, view storedView) (*chschema.ObservedViewStorage, error) {
	list := plainColumnList(view.statement)
	if list == "" {
		return nil, nil
	}
	given, unread, err := r.givenColumns(ctx, view.query)
	if err != nil {
		return nil, err
	}
	if unread == "" && slices.EqualFunc(columnElements(list), given, slices.Equal[[]string]) {
		// An explicit list in a schema still has to match the stored types.
		return &chschema.ObservedViewStorage{StoredColumns: list}, nil
	}
	return &chschema.ObservedViewStorage{PlainColumns: list, ColumnsUnread: unread}, nil
}

func plainColumnList(statement string) string {
	tokens := chengine.Tokens(statement)
	depth, open := 0, 0
	for i, tok := range tokens {
		switch {
		case depth == 0 && tok.MatchIdentifierValue("AS") && !objectNamePart(tokens, i):
			return ""
		case tok.MatchOperatorValue("("):
			if depth == 0 {
				open = tok.End
			}
			depth++
		case tok.MatchOperatorValue(")") && depth > 0:
			depth--
			if depth == 0 {
				return strings.TrimSpace(statement[open:tok.Start])
			}
		}
	}
	return ""
}
