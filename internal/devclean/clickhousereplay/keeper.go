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
//     the statement names the UUID;
//   - the statement names no UUID of its own, which would be the UUID of the
//     table the same statement created wherever it ran before.
//
// Everything else stays refused: a path written without {uuid} or computed
// from an expression, a materialized view's inner table, whose UUID the replay
// does not assign, any other database engine, and a bare engine on a server
// whose setting could not be read.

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
	uuidMacro                  = "{uuid}"
	atomicDatabaseEngine       = "Atomic"
	replicatedDatabaseEngine   = "Replicated"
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
	return placement
}

// replicatedTable is a statement that creates a table of a Replicated MergeTree
// engine, as [readReplicatedTable] reads it.
type replicatedTable struct {
	// engine is the engine's name, upper case.
	engine string
	// view reports that the statement creates a materialized view, whose
	// inner table takes the engine.
	view bool
	// engineIndex is the index of the engine's name.
	engineIndex int
	// namesPath reports that the engine's arguments begin with its replica
	// path; see [engineNamesPath].
	namesPath bool
	// path is the text of the first argument when it is one string literal,
	// and pathLiteral reports that it is.
	path        string
	pathLiteral bool
	// ownUUID reports that the statement names the table's UUID.
	ownUUID bool
	// insertAt is the byte offset after the table's name, where a UUID clause
	// goes.
	insertAt int
}

// readReplicatedTable reads tokens as a statement that creates a table or a
// materialized view of a Replicated MergeTree engine, and reports false for
// any other statement.
func readReplicatedTable(tokens []lexer.Token) (replicatedTable, bool) {
	if len(tokens) == 0 || !isClickHouseCreateVerb(replay.NormalizedIdentifier(tokens[0])) ||
		replay.UsesTemporaryObject(tokens) {
		return replicatedTable{}, false
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound {
		return replicatedTable{}, false
	}
	kind := replay.NormalizedIdentifier(tokens[kindIndex])
	if kind != "TABLE" && kind != "MATERIALIZED" {
		return replicatedTable{}, false
	}
	nameIndex := replay.ObjectNameIndex(tokens, kindIndex)
	_, afterName := replay.QualifiedIdentifierAt(tokens, nameIndex)
	if afterName <= nameIndex {
		return replicatedTable{}, false
	}
	engineIndex := topLevelEngineNameIndex(tokens, afterName)
	if engineIndex == replay.MutationTargetNotFound {
		return replicatedTable{}, false
	}
	engine := replay.NormalizedIdentifier(tokens[engineIndex])
	if !isReplicatedClickHouseEngine(engine) {
		return replicatedTable{}, false
	}
	path, pathLiteral := literalPathArgument(tokens, engineIndex)
	return replicatedTable{
		engine:      engine,
		view:        kind == "MATERIALIZED",
		engineIndex: engineIndex,
		namesPath:   engineNamesPath(tokens, engineIndex),
		path:        path,
		pathLiteral: pathLiteral,
		ownUUID:     clickHouseKeywordSequenceAt(tokens, afterName, "UUID"),
		insertAt:    tokens[afterName-1].End,
	}, true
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

// topLevelEngineNameIndex returns the index of the engine name of the ENGINE
// clause at the top level after start, as replay.TopLevelValueAfterKeyword
// finds its value, or replay.MutationTargetNotFound.
func topLevelEngineNameIndex(tokens []lexer.Token, start int) int {
	depth := 0
	for index := max(start, 0); index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && replay.NormalizedIdentifier(tokens[index]) == "SELECT":
			return replay.MutationTargetNotFound
		case depth == 0 && clickHouseKeywordSequenceAt(tokens, index, "ENGINE"):
			index++
			if index < len(tokens) && tokens[index].MatchOperatorValue("=") {
				index++
			}
			if index < len(tokens) {
				return index
			}
			return replay.MutationTargetNotFound
		}
	}
	return replay.MutationTargetNotFound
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
	case table.view:
		return "a materialized view's inner table takes a replica path from a UUID the replay does not assign"
	case table.ownUUID:
		return "the statement names the table's UUID, which the replica path is derived from, " +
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
	if placement.databaseEngine != atomicDatabaseEngine {
		return stmt
	}
	table, ok := readReplicatedTable(replay.Tokens(stmt, lexerOptions()))
	if !ok || table.view || table.ownUUID {
		return stmt
	}
	return stmt[:table.insertAt] + " UUID '" + freshUUID() + "'" + stmt[table.insertAt:]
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
