package clickhousereplay

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A table of a Replicated MergeTree engine registers in the cluster's Keeper
// under a replica path, and every table that registers under the same path is
// a replica of the same data. A path is not owned by a database: a table in
// the dev database that lands on the path of a production table joins
// production's replica set, receives its parts, and sends it what the replay
// writes. So the guard accepts such a table only where it can prove that the
// path is new, when three facts hold:
//
//   - the path contains the {uuid} macro, so it names the table's UUID and no
//     other table's. A bare engine, written without arguments or with a column
//     such as a version column as its first, takes the server's
//     default_replica_path setting, which the guard reads; an engine whose
//     arguments begin with the path takes that, which has to be one string
//     literal. That second form is what a checkpoint or a generated migration
//     writes for a table created with the bare form, since the server reports
//     the engine with its default arguments filled in;
//   - the UUID is fresh: a Replicated database gives every table it creates a
//     new one, and on an Atomic database the replay gives the statement one
//     ([sessionGuard.Rewrite]), since the server refuses {uuid} there unless
//     the statement names the UUID. The inner table of a materialized view
//     gets a new one from the server in both, and the server expands {uuid}
//     to it. Measured on 24.10, 26.3 and 26.12: the same statement, run
//     again after its view was dropped or replaced, registers another path;
//   - the statement names no UUID of its own, which would be the UUID of the
//     table the same statement created wherever it ran before. A view names
//     its inner table's with TO INNER UUID.
//
// Everything else stays refused: a path written without {uuid} or computed
// from an expression, the tables of a window view, any other database engine,
// and a bare engine on a server whose setting could not be read.

// keeperPlacement is what the replay session says about where a bare
// Replicated MergeTree engine places a table: the engine of the session's
// current database and the server's default_replica_path. The zero value read
// nothing, and a guard holding it refuses every Replicated engine.
type keeperPlacement struct {
	// read reports that both values below were read.
	read bool
	// databaseEngine is the engine of the session's current database, such
	// as Atomic or Replicated.
	databaseEngine string
	// replicaPath is the server's default_replica_path setting.
	replicaPath string
	// unread says why the values could not be read, when read is false.
	unread string
	// noKeeper reports that the server was read to have no Keeper
	// connection, so it creates no table of a Replicated engine whatever its
	// replica path. A read that failed leaves it false, and the server
	// decides.
	noKeeper bool
}

// unreadReason says why the placement decides nothing: the read that failed,
// or for the zero value, that nothing was read.
func (p keeperPlacement) unreadReason() string {
	if p.unread != "" {
		return p.unread
	}
	return "Ptah has not read the engine of the dev database and the server's default_replica_path, " +
		"which decide whether the replica path is new"
}

const (
	currentDatabaseEngineQuery = `SELECT engine FROM system.databases WHERE name = currentDatabase()`
	defaultReplicaPathQuery    = `SELECT value FROM system.server_settings WHERE name = 'default_replica_path'`
	// keeperConnectionTableQuery reports whether the server has the table
	// keeperConnectionsQuery reads: 24.10 configured with no Keeper has none,
	// and a query of it fails there as one of a table that does not exist.
	keeperConnectionTableQuery = `SELECT count() FROM system.tables ` +
		`WHERE database = 'system' AND name = 'zookeeper_connection'`
	keeperConnectionsQuery   = `SELECT count() FROM system.zookeeper_connection`
	uuidMacro                = "{uuid}"
	atomicDatabaseEngine     = "Atomic"
	replicatedDatabaseEngine = "Replicated"
)

// readKeeperPlacement reads what session says about a bare Replicated engine's
// replica path. A value it cannot read leaves the placement unread, and the
// guard then refuses the engine with the reason; the run itself goes on,
// since a migration history with no Replicated table needs neither value.
func readKeeperPlacement(ctx context.Context, session replay.Session) keeperPlacement {
	var placement keeperPlacement
	if err := session.QueryRowContext(ctx, currentDatabaseEngineQuery).Scan(&placement.databaseEngine); err != nil {
		placement.unread = fmt.Sprintf("Ptah could not read the engine of the dev database: %v", err)
		return placement
	}
	if err := session.QueryRowContext(ctx, defaultReplicaPathQuery).Scan(&placement.replicaPath); err != nil {
		placement.unread = fmt.Sprintf("Ptah could not read the server's default_replica_path: %v", err)
		return placement
	}
	placement.read = true
	placement.noKeeper = readNoKeeper(ctx, session)
	return placement
}

// readNoKeeper reports that session's server has no Keeper connection: no
// system.zookeeper_connection table, or one with no row. A read that fails
// reports false.
func readNoKeeper(ctx context.Context, session replay.Session) bool {
	var tables uint64
	if err := session.QueryRowContext(ctx, keeperConnectionTableQuery).Scan(&tables); err != nil {
		return false
	}
	if tables == 0 {
		return true
	}
	var connections uint64
	if err := session.QueryRowContext(ctx, keeperConnectionsQuery).Scan(&connections); err != nil {
		return false
	}
	return connections == 0
}

// refuseReplicatedWithoutKeeper refuses a statement that gives a table a
// Replicated MergeTree engine on a server placement read to have no Keeper
// connection. The server refuses such a table too (code 225), but names
// neither the database nor what chose the engine; this refusal is reached on
// a run that trusts its SQL as well, since it is about what the server can
// do, not about where a table's data lands. A shadow or dev database without
// Keeper replays no history that creates a Replicated table, and takes no
// Replicated --migrations-engine for its revision table.
func refuseReplicatedWithoutKeeper(tokens []lexer.Token, engines []int, placement keeperPlacement) error {
	if !placement.noKeeper {
		return nil
	}
	for _, engineIndex := range engines {
		engine := replay.NormalizedIdentifier(tokens[engineIndex])
		if strings.HasPrefix(engine, "REPLICATED") {
			return &replay.Refusal{
				Dialect:   platform.ClickHouse,
				Operation: engine + " table engine",
				Reason: "the server of the shadow or dev database has no Keeper connection, " +
					"and a table of a Replicated engine needs one",
				Remedy: "give the replay a database on a server with Keeper, " +
					"or a --migrations-engine without Replicated when the engine is the revision table's",
			}
		}
	}
	return nil
}

// createdObject is a statement that creates a table, or a view of a kind that
// may name a table engine, as [readCreatedObject] reads it.
type createdObject struct {
	// kind is the object's kind, upper case: TABLE, MATERIALIZED, WINDOW or
	// LIVE.
	kind string
	// afterName is the index of the first token after the object's name.
	afterName int
}

// readCreatedObject reads tokens as a statement that creates a table or a
// view, CREATE or REPLACE, and reports false for any other statement and for a
// TEMPORARY object, which the guard refuses on its own.
func readCreatedObject(tokens []lexer.Token) (createdObject, bool) {
	if len(tokens) == 0 || !isClickHouseCreateVerb(replay.NormalizedIdentifier(tokens[0])) ||
		usesTemporaryObject(tokens) {
		return createdObject{}, false
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound {
		return createdObject{}, false
	}
	kind := replay.NormalizedIdentifier(tokens[kindIndex])
	if !isClickHouseTableLikeKind(kind) {
		return createdObject{}, false
	}
	nameIndex := replay.ObjectNameIndex(tokens, kindIndex)
	_, afterName := replay.QualifiedIdentifierAt(tokens, nameIndex)
	if afterName <= nameIndex {
		return createdObject{}, false
	}
	return createdObject{kind: kind, afterName: afterName}, true
}

// ownUUID reports that the statement names a UUID for a table it creates: its
// own after the name, or a view's inner table's in TO INNER UUID. UUID is read
// as that clause only in front of a string literal, where no sorting key can
// place a column of that name.
func (o createdObject) ownUUID(tokens []lexer.Token) bool {
	depth := 0
	for index := o.afterName; index < len(tokens)-1; index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth > 0:
		case beginsQuery(tokens, index):
			return false
		case clickHouseKeywordSequenceAt(tokens, index, "UUID") && tokens[index+1].Type == lexer.TokenString:
			return true
		}
	}
	return false
}

// view reports that the object is a view, whose engine clauses give its inner
// tables their engines.
func (o createdObject) view() bool {
	return o.kind != "TABLE"
}

// replicatedTable is the engine clause at engineIndex, a Replicated MergeTree
// engine, as the statement o read gives it.
func (o createdObject) replicatedTable(tokens []lexer.Token, engineIndex int) replicatedTable {
	path, pathLiteral := literalPathArgument(tokens, engineIndex)
	return replicatedTable{
		engine:      replay.NormalizedIdentifier(tokens[engineIndex]),
		view:        o.view(),
		windowView:  o.kind == "WINDOW",
		engineIndex: engineIndex,
		namesPath:   engineNamesPath(tokens, engineIndex),
		path:        path,
		pathLiteral: pathLiteral,
		ownUUID:     o.ownUUID(tokens),
		insertAt:    tokens[o.afterName-1].End,
	}
}

// replicatedTable is one engine clause of a Replicated MergeTree engine, in a
// statement that creates a table or a view, as [readReplicatedTable] and
// [createdObject.replicatedTable] read it.
type replicatedTable struct {
	// engine is the engine's name, upper case.
	engine string
	// view reports that the statement creates a view, a materialized view or
	// a window view, whose inner table takes the engine.
	view bool
	// windowView reports a window view, which creates a table for each of its
	// engine clauses.
	windowView bool
	// engineIndex is the index of the engine's name.
	engineIndex int
	// namesPath reports that the engine's arguments begin with its replica
	// path; see [engineNamesPath].
	namesPath bool
	// path is the text of the first argument when it is one string literal,
	// and pathLiteral reports that it is.
	path        string
	pathLiteral bool
	// ownUUID reports that the statement names a UUID for a table it
	// creates; see [createdObject.ownUUID].
	ownUUID bool
	// insertAt is the byte offset after the table's name, where a UUID clause
	// goes.
	insertAt int
}

// readReplicatedTable reads tokens as a statement that creates a table or a
// view with a Replicated MergeTree engine in one of its engine clauses, and
// returns the first such clause. It reports false for any other statement.
func readReplicatedTable(tokens []lexer.Token) (replicatedTable, bool) {
	object, ok := readCreatedObject(tokens)
	if !ok {
		return replicatedTable{}, false
	}
	for _, engineIndex := range topLevelEngineNameIndexes(tokens, object.afterName) {
		if isReplicatedClickHouseEngine(replay.NormalizedIdentifier(tokens[engineIndex])) {
			return object.replicatedTable(tokens, engineIndex), true
		}
	}
	return replicatedTable{}, false
}

// literalPathArgument returns the text of the engine's first argument when it
// is one string literal followed by a comma or the closing parenthesis, and
// reports false for any other first argument, such as a concatenation, a
// function call or a macro the literal does not spell out.
func literalPathArgument(tokens []lexer.Token, engineIndex int) (string, bool) {
	open, literal, next := engineIndex+1, engineIndex+2, engineIndex+3
	if next >= len(tokens) || !tokens[open].MatchOperatorValue("(") || tokens[literal].Type != lexer.TokenString {
		return "", false
	}
	if !tokens[next].MatchOperatorValue(",") && !tokens[next].MatchOperatorValue(")") {
		return "", false
	}
	return lexer.StringValue(tokens[literal].Value, lexerOptions())
}

// isClickHouseCreateVerb reports a first word that creates a table: CREATE,
// which CREATE OR REPLACE begins with too, and REPLACE, which replaces a
// table with a new one.
func isClickHouseCreateVerb(verb string) bool {
	return verb == "CREATE" || verb == "REPLACE"
}

// isReplicatedClickHouseEngine reports a Replicated MergeTree engine: the
// prefix Replicated in front of a MergeTree engine the guard confines.
func isReplicatedClickHouseEngine(engine string) bool {
	base, replicated := strings.CutPrefix(engine, "REPLICATED")
	return replicated && strings.HasSuffix(base, "MERGETREE") && isConfinedClickHouseEngine(base)
}

// topLevelEngineNameIndexes returns the index of the engine name of every
// engine clause at the top level after start, up to the statement's query
// ([sourceQueryStart]): a table's ENGINE, a view's, and a window view's INNER
// ENGINE, which comes first there. A window view takes both, so reading the
// first clause alone accepts a second one the server creates a table with. The
// word engine in the query is a name, as in `AS WITH 1 AS x SELECT name FROM
// system.tables WHERE engine = 'Memory'`, however the query begins.
//
// The keyword ENGINE is a clause unless it follows BY, KEY or a comma, where
// the server reads it as a column of a sorting or partition key. The = after
// it is optional, as it is to the server. A clause with no name after it
// returns nothing.
func topLevelEngineNameIndexes(tokens []lexer.Token, start int) []int {
	var indexes []int
	depth := 0
	query := sourceQueryStart(tokens, enclosingGroups(tokens), start)
	for index := max(start, 0); index < query; index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth > 0:
		case clickHouseKeywordSequenceAt(tokens, index, "ENGINE") && !followsKeyColumnList(tokens, index):
			name := index + 1
			if name < len(tokens) && tokens[name].MatchOperatorValue("=") {
				name++
			}
			if name < len(tokens) {
				indexes = append(indexes, name)
			}
		}
	}
	return indexes
}

// beginsQuery reports a SELECT at index that begins the statement's query: one
// that follows AS, or the last parenthesis of a WITH clause. Anywhere else the
// word is a name, such as a view of a DEPENDS ON list, which a statement can
// state in front of its engine: a scan that ended there would miss the engine.
func beginsQuery(tokens []lexer.Token, index int) bool {
	return index > 0 && clickHouseKeywordSequenceAt(tokens, index, "SELECT") &&
		(clickHouseKeywordSequenceAt(tokens, index-1, "AS") || tokens[index-1].MatchOperatorValue(")"))
}

// followsKeyColumnList reports a token at index that follows BY, KEY or a
// comma, where a word is a column of an ORDER BY, PARTITION BY, SAMPLE BY or
// PRIMARY KEY list rather than a clause keyword.
func followsKeyColumnList(tokens []lexer.Token, index int) bool {
	if index == 0 {
		return false
	}
	previous := tokens[index-1]
	return previous.MatchOperatorValue(",") ||
		clickHouseKeywordSequenceAt(tokens, index-1, "BY") || clickHouseKeywordSequenceAt(tokens, index-1, "KEY")
}

// engineNamesPath reports an engine name followed by arguments that begin with
// the replica path, as the server reads them: a list that is not empty and
// whose first argument is not a column. ReplicatedMergeTree() names no path,
// as the bare name does not, and neither does ReplicatedReplacingMergeTree(ver),
// whose first argument is the version column of the underlying engine; the
// server gives both its default_replica_path. Any other first argument names
// a path, an expression included: the server evaluates
// concat('/clickhouse/tables/', 'x') to a fixed path.
func engineNamesPath(tokens []lexer.Token, engineIndex int) bool {
	open := engineIndex + 1
	if open >= len(tokens) || !tokens[open].MatchOperatorValue("(") {
		return false
	}
	first := open + 1
	if first >= len(tokens) {
		return true
	}
	return !tokens[first].MatchOperatorValue(")") && !isColumnArgument(tokens, first)
}

// isColumnArgument reports an engine argument at index that is one identifier
// followed by a comma or the closing parenthesis: a column of the table, which
// the server reads as a parameter of the underlying engine. An identifier that
// begins a function call or an expression is not one.
func isColumnArgument(tokens []lexer.Token, index int) bool {
	next := index + 1
	return tokens[index].Type == lexer.TokenIdentifier && next < len(tokens) &&
		(tokens[next].MatchOperatorValue(",") || tokens[next].MatchOperatorValue(")"))
}

// refuseUnconfinedReplicatedTable refuses table, a statement that creates a
// Replicated MergeTree table, when placement does not prove the replica path
// new; see the note at the top of this file.
func refuseUnconfinedReplicatedTable(table replicatedTable, placement keeperPlacement) error {
	reason := unconfinedReplicatedReason(table, placement)
	if reason == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: table.engine + " table engine",
		Reason:    reason,
	}
}

// unconfinedReplicatedReason says why the replica path of table is not
// proven new, or is empty when it is.
func unconfinedReplicatedReason(table replicatedTable, placement keeperPlacement) string {
	switch {
	case table.namesPath && !table.pathLiteral:
		return "its first argument is not one string literal, so the guard cannot read the Keeper replica path it names, " +
			"and a table registered under the same path in any database joins that table's replica set"
	case table.namesPath && !strings.Contains(table.path, uuidMacro):
		return fmt.Sprintf("its replica path %q does not contain %s, and a table registered under the same path "+
			"in any database joins that table's replica set; write the engine without arguments, "+
			"so the server derives the path from the table's UUID", table.path, uuidMacro)
	case table.windowView:
		return "a window view's table takes a replica path from a UUID the replay does not assign"
	case table.ownUUID:
		return "the statement names the UUID of the table, which the replica path is derived from, " +
			"so the replayed table would register under the path of the table the same statement created before"
	case !placement.read:
		return placement.unreadReason()
	case !table.namesPath && !strings.Contains(placement.replicaPath, uuidMacro):
		return fmt.Sprintf("the server's default_replica_path %q does not contain %s, "+
			"so the path the server derives is not unique to the replayed table", placement.replicaPath, uuidMacro)
	case placement.databaseEngine != atomicDatabaseEngine && placement.databaseEngine != replicatedDatabaseEngine:
		return fmt.Sprintf("a database of engine %s gives the table no fresh UUID to derive the replica path from",
			placement.databaseEngine)
	}
	return ""
}

// rewriteReplicatedTable returns stmt with a fresh table UUID after the table
// name when it creates a table of a Replicated MergeTree engine on an Atomic
// database and names no UUID of its own, and stmt otherwise.
//
// On an Atomic database the server gives every table a random UUID when the
// statement names none, so naming a fresh one changes nothing but what the
// server accepts: it expands {uuid} in a replica path only for a UUID the
// statement names. A Replicated database expands it without one, and gets
// none here.
func rewriteReplicatedTable(stmt string, placement keeperPlacement) string {
	return rewriteReplicatedTableWith(stmt, placement, freshUUID())
}

// rewriteReplicatedTableWith is [rewriteReplicatedTable] with uuid as the
// table's UUID.
func rewriteReplicatedTableWith(stmt string, placement keeperPlacement, uuid string) string {
	if placement.databaseEngine != atomicDatabaseEngine {
		return stmt
	}
	table, ok := readReplicatedTable(replay.Tokens(stmt, lexerOptions()))
	if !ok || table.view || table.ownUUID {
		return stmt
	}
	return stmt[:table.insertAt] + " UUID '" + uuid + "'" + stmt[table.insertAt:]
}

// confineMetadataTable returns stmt, a statement that creates one of the
// migrator's own tables with the engine the run was configured with, as a
// replay creates it on the dev database: a Replicated MergeTree engine whose
// first two arguments are string literals loses them, and keeps every other
// argument, such as a version column. The server then gives the table its
// default_replica_path and default_replica_name, and the statement goes
// through the rule every replayed table does.
//
// The engine is configured for the target database, where a fixed replica
// path is how a revision table on every node joins one replica set. On the
// dev database the same path registers the replay's revision table as one
// more replica of the target's, so the path is the one part of the engine a
// replay cannot keep. Any other statement, an engine whose first two
// arguments are not both string literals among them, is returned as written,
// and the guard decides it.
func confineMetadataTable(stmt string) string {
	tokens := replay.Tokens(stmt, lexerOptions())
	table, ok := readReplicatedTable(tokens)
	if !ok || table.view || !table.pathLiteral {
		return stmt
	}
	path, comma, name, after := table.engineIndex+2, table.engineIndex+3, table.engineIndex+4, table.engineIndex+5
	if after >= len(tokens) || !tokens[comma].MatchOperatorValue(",") || tokens[name].Type != lexer.TokenString {
		return stmt
	}
	switch {
	case tokens[after].MatchOperatorValue(")"):
		return stmt[:tokens[path].Start] + stmt[tokens[after].Start:]
	case tokens[after].MatchOperatorValue(",") && after+1 < len(tokens):
		return stmt[:tokens[path].Start] + stmt[tokens[after+1].Start:]
	}
	return stmt
}

// freshUUID returns a random version 4 UUID in its canonical text form.
func freshUUID() string {
	var b [16]byte
	// crypto/rand.Read never returns an error; it crashes the program when
	// the system cannot supply randomness.
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
