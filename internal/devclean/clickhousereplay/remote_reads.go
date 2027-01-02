package clickhousereplay

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/clickhousereadfailure"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A read through another server takes the session's limits there and checks
// them under the overflow modes of the user the call or the cluster names,
// from that user's settings profile, which the replay does not read. Measured
// on 26.11 and 24.10 over a real connection, with prefer_localhost_replica = 0
// in the statement (at its default of 1, remote on the server's own address
// runs as the calling user and ignores the named one, so a wrong password
// still returns every row; at 0 a wrong password fails with code 516): as a
// user whose profile sets distinct_overflow_mode and set_overflow_mode to
// break, an INSERT ... SELECT DISTINCT of 1000000 rows through remote, or
// through a Distributed table whose cluster names that user, stores 524288
// rows on 26.11 and 458752 on 24.10 with success under the session's
// max_rows_in_distinct = 500000, where the same read of the local table fails
// with code 191. A read through either with an IN over a subquery of 1000
// rows stores no row under max_rows_in_set = 500. The session's limit also
// replaces the remote user's own limit of the same name. The *Cluster table
// functions send their reads to the nodes of a cluster too, and are refused
// with remote without a measurement of their own.
//
// A table of the dev database is created by the history, so its CREATE shows
// the call or the engine. An object outside the dev database does not: a
// Distributed table there, or a view or a Merge table over one, reads on
// another server the same way. So does a table of the dev database whose
// engine reads a table of another database: measured with a Distributed table
// of another database as the target and the profile above, SELECT DISTINCT
// through Buffer('other', 'd', ...) keeps 458752 rows on 24.10, and through
// Alias('other', 'd') 524288 rows on 26.11, which is the only line with that
// engine. Both are read as an object outside the dev database
// ([targetEngines]).
//
// The other engines whose arguments name something carry no such read. Merge
// is read as merge() is, by its database. Join and Set name no table: they
// hold the rows an INSERT gives them, and joinGet and IN read those rows on
// the dev server. Dictionary names a dictionary, which loads from its source
// outside the session's limits (below). View and MaterializedView read
// through their SELECT, which the guard reads as a statement, and the TO of a
// materialized view is a write target. Null names nothing, KeeperMap names a
// Keeper path and EmbeddedRocksDB keeps its rows on the dev server. The
// integration engines (MySQL, PostgreSQL, MongoDB, URL, S3, HDFS, Kafka,
// RabbitMQ, NATS, ODBC, JDBC, SQLite, Redis and the rest) reach another
// system, not a ClickHouse server under the session's limits: the rows they
// bring back meet those limits on the dev server, under the session's own
// overflow modes. A run that does not trust its SQL refuses each of them by
// name; even pointed at a ClickHouse server's MySQL or PostgreSQL port, the
// query runs there without the dev session's settings, as it does in
// production.
//
// A dictionary is not such a read: measured on both lines, a dictionary whose
// ClickHouse source names that user, with or without a host, loads every row
// of its source under the session's max_rows_to_read = 5, and the statement
// that reads the dictionary fails with code 158. So a dictionary of another
// database that dictGet, dictHas, dictIsIn or dictionary() reads is no cut
// read, and neither is a Join table of another database, which joinGet reads
// from the rows it holds on the dev server, nor DESCRIBE, which reads no row.
// Parallel replicas are not either: a read sent to a cluster's replicas that
// way fails with code 191 under the same DISTINCT and IN limits.
//
// The server's catalog databases are read on the dev server, apart from a
// table a user created there: system holds the server's logs, of the
// MergeTree family, and the tables of the System engines, and a Distributed
// table created in system reads on another server as one of any other
// database does. INFORMATION_SCHEMA holds views, which a user can add to.
// While the session bounds a limit an overflow mode cuts, the guard reads
// the tables of those databases whose engine is neither a System engine nor
// of the MergeTree family at the start of the session, and refuses a read of
// one ([catalogTablesQuery]), however the statement names it: in a table
// position, through loop and the other table functions over one table, and as
// the target of a Buffer or an Alias table ([reach]). merge() and a Merge
// table pick tables by a pattern, so over a catalog database either is
// refused while the session lists any table of it. The server's own tables of
// other engines, its views and Proxy tables among them, are refused with them,
// INFORMATION_SCHEMA.TABLES on a run that trusts its SQL included, and the
// refusal says why: the guard cannot tell them from a user's table of the same
// engine. Measured on 26.11 and 24.10, a view a user creates in
// INFORMATION_SCHEMA has the engine of the server's views there, a UUID of
// zeros, an empty metadata path, no data path, has_own_data 0 and a
// modification time of 1970, as they do. The one difference in the row is the
// SQL SECURITY INVOKER the server writes into the stored statement of its own
// views, and a user who writes that clause gets it too. A user can also drop a
// view of the server there, INFORMATION_SCHEMA.STATISTICS for one, and create
// another of the same name, which stands until the server restarts. So neither
// a column of system.tables nor a name tells the two apart.

// remoteTableFunctions are the table functions, lower case, that send a query
// to another server as the user the call names: remote, remoteSecure,
// cluster and clusterAllReplicas. Every other function of
// [externalTableFunctions] whose name ends in cluster sends its read to the
// nodes of a cluster, and [sendsToAnotherServer] reads it too. A table engine
// that reads through another server is the Distributed engine, or an engine
// over a table of another database ([targetEngines]).
var remoteTableFunctions = map[string]bool{
	"remote": true, "remotesecure": true, "cluster": true, "clusterallreplicas": true,
}

// sendsToAnotherServer reports a table function, by its lower-case name, that
// sends a query to another server.
func sendsToAnotherServer(lower string, _ bool) bool {
	return remoteTableFunctions[lower] || externalTableFunctions()[lower] && strings.HasSuffix(lower, "cluster")
}

// unclassifiedTableFunction reports a call where a table expression begins
// whose lower-case name no table function list of the guard holds and the
// server lists as a table function, in known, or any such name where known is
// nil, as in a guard built without a session. The guard cannot tell what such
// a function reads. A name the server does not list is a parameterized view
// of the dev database, since the call is not qualified: the server reads
// SELECT * FROM pv(p = 1) as a read of the view pv of the current database.
func unclassifiedTableFunction(known map[string]bool) func(string, bool) bool {
	return func(lower string, inTableExpression bool) bool {
		if !inTableExpression || localTableFunctions[lower] || externalTableFunctions()[lower] ||
			remoteTableFunctions[lower] {
			return false
		}
		return known == nil || known[lower]
	}
}

// distributedEngine names the Distributed engine. The name is compared in any
// letter case, so a spelling the server refuses is refused here too.
const distributedEngine = "Distributed"

// remoteRead names the first read in tokens that runs on another server: a
// call of a table function [sendsToAnotherServer] reports, or a table or view
// created with the Distributed engine. It returns "" when there is none.
func remoteRead(tokens []lexer.Token) string {
	if name := tableFunctionCall(tokens, sendsToAnotherServer); name != "" {
		return name + " table function"
	}
	object, ok := readCreatedObject(tokens)
	if !ok {
		return ""
	}
	for _, engineIndex := range topLevelEngineNameIndexes(tokens, object.afterName) {
		if strings.EqualFold(tokenText(tokens[engineIndex]), distributedEngine) {
			return distributedEngine + " engine"
		}
	}
	return ""
}

// writeOutsideDevDatabase names the first object outside database that
// tokens write, as a run that does not trust its SQL reads them: the target
// of an INSERT, and the targets of RENAME, EXCHANGE, MOVE PARTITION and a
// view's TO. It returns "" when there is none, and the error of a target it
// cannot read.
func writeOutsideDevDatabase(tokens []lexer.Token, database string) (string, error) {
	for _, check := range []func(string, []lexer.Token) error{
		validateClickHouseInsertTarget, validateClickHouseSecondaryTargets,
	} {
		err := check(database, tokens)
		var refusal *replay.Refusal
		switch {
		case err == nil:
		case errors.As(err, &refusal):
			return refusal.Operation, nil
		default:
			return "", err
		}
	}
	return "", nil
}

// describes reports a DESCRIBE statement, which reads no row.
func describes(tokens []lexer.Token) bool {
	return lexer.KeywordsAt(tokens, 0, "DESCRIBE") || lexer.KeywordsAt(tokens, 0, "DESC")
}

// remoteReads is what the session tells the guard about the reads that can run
// on another server: the overflow modes its limits are cut by
// ([cutModes]), and, where there are any, the server's table functions and
// the tables of its catalog databases that a user created ([readRemoteReads]).
type remoteReads struct {
	modes          map[string][]string
	tableFunctions map[string]bool
	catalog        map[string]bool
}

// The reasons end the refusals of [refuseRemoteRead], after the limits the
// session bounds, and the remedies follow them.
const (
	reasonOfRead = ", and the read runs on another server under that bound, as the user the call or the cluster " +
		"names, whose settings profile the replay did not read and can set the bound's overflow mode to break, so " +
		"the statement can stop at the bound and keep what it has, where production runs it under the server's " +
		"default and keeps every row"
	reasonOfUnclassified = ", and the guard cannot tell what the table function reads: it can read on another " +
		"server under that bound, as a user whose settings profile the replay did not read and can set the bound's " +
		"overflow mode to break, so the statement can stop at the bound and keep what it has, where production " +
		"runs it under the server's default and keeps every row"
	reasonOfOutside = ", and an object outside the dev database can be a Distributed table, or a view or a Merge " +
		"table over one, which reads on another server under that bound, as the user its cluster names, whose " +
		"settings profile the replay did not read and can set the bound's overflow mode to break, so the " +
		"statement can stop at the bound and keep what it has, where production runs it under the server's " +
		"default and keeps every row"
	reasonOfWrite = ", and an object outside the dev database can be a Distributed table, or a view over one, " +
		"which sends the rows written to it to another server, where they run under that bound as the user its " +
		"cluster names, whose settings profile the replay did not read and can set the bound's overflow mode to " +
		"break, so the write can stop at the bound and keep what it has, where production runs it under the " +
		"server's default and keeps every row"
	reasonOfMove = ", and an object outside the dev database can be a Distributed table, which RENAME or EXCHANGE " +
		"brings into the dev database, where a later read of it runs on another server under that bound, as the " +
		"user its cluster names, whose settings profile the replay did not read and can set the bound's overflow " +
		"mode to break, so the read can stop at the bound and keep what it has, where production runs it under " +
		"the server's default and keeps every row"
	remedyOfMove = "rename and exchange objects of the dev database alone, or remove the limits from the dev URL " +
		"or from the settings profile of the connection's user"
	remedyOfRead = "read from tables of the dev database, or remove the limits from the dev URL or from the " +
		"settings profile of the connection's user"
	remedyOfObject = "read from objects of the dev database, or remove the limits from the dev URL or from the " +
		"settings profile of the connection's user"
	remedyOfWrite = "write to objects of the dev database, or remove the limits from the dev URL or from the " +
		"settings profile of the connection's user"
)

// refuseRemoteRead refuses a statement that reads through another server, or
// reads or writes an object outside the dev database, while the session
// bounds a limit an overflow mode cuts ([cutModes]), on every run, a run that
// trusts its SQL included. A run that does not trust its SQL refuses each of
// these earlier, for where it reaches. A DESCRIBE reads no row, and a read of
// a dictionary or a Join table cannot keep part of its rows, so neither is
// refused here.
func refuseRemoteRead(tokens []lexer.Token, reads remoteReads, database string) error {
	if len(reads.modes) == 0 || describes(tokens) {
		return nil
	}
	bounded := "the dev session bounds " + strings.Join(boundedLimits(reads.modes), ", ")
	refusal := func(operation, reason, remedy string) error {
		return &replay.Refusal{Dialect: platform.ClickHouse, Operation: operation, Reason: bounded + reason, Remedy: remedy}
	}
	if operation := remoteRead(tokens); operation != "" {
		return refusal(operation, reasonOfRead, remedyOfRead)
	}
	if name := tableFunctionCall(tokens, unclassifiedTableFunction(reads.tableFunctions)); name != "" {
		return refusal(name+" table function", reasonOfUnclassified, remedyOfRead)
	}
	operation, err := writeOutsideDevDatabase(tokens, database)
	if err != nil {
		return err
	}
	switch {
	case operation == "":
	case lexer.KeywordsAt(tokens, 0, "RENAME"), lexer.KeywordsAt(tokens, 0, "EXCHANGE"):
		return refusal(operation, reasonOfMove, remedyOfMove)
	default:
		return refusal(operation, reasonOfWrite, remedyOfWrite)
	}
	if object := otherDatabaseObject(tokens, reach{dev: database, reads: cutReads, catalog: reads.catalog}); object != "" {
		return refusal(object, reasonOfOutside, remedyOfObject)
	}
	return nil
}

// tableFunctionsQuery lists the server's table functions, lower case.
const tableFunctionsQuery = "SELECT arrayStringConcat(groupArray(lower(name)), '\\n') FROM system.table_functions"

// catalogTablesQuery lists the tables of [readableDatabases] whose engine is
// neither a System engine nor of the MergeTree family, as database.name.
// Measured on 26.11, the server keeps there the views of INFORMATION_SCHEMA
// and information_schema, its logs, of the MergeTree family, the Proxy tables
// over them (all_error_log and the like) and StorageSystemInstrumentation, and
// on 24.10 the views, the logs, MySQLBinlogs and StorageSystemProjections.
const catalogTablesQuery = "SELECT arrayStringConcat(groupArray(concat(database, '.', name)), '\\n') " +
	"FROM system.tables WHERE database IN ('system', 'INFORMATION_SCHEMA', 'information_schema') " +
	"AND NOT startsWith(engine, 'System') AND NOT endsWith(engine, 'MergeTree')"

// readRemoteReads returns modes with what the guard reads of the server at
// the start of a session whose limits an overflow mode cuts: its table
// functions and the tables of its catalog databases [catalogTablesQuery]
// lists. It returns the error of a read that fails, since the guard cannot
// then tell a parameterized view from a table function, or a catalog table
// that reads on another server from one that does not.
func readRemoteReads(ctx context.Context, session replay.Session, modes map[string][]string) (remoteReads, error) {
	if len(modes) == 0 {
		return remoteReads{}, nil
	}
	tableFunctions, err := readNameSet(ctx, session, tableFunctionsQuery)
	if err != nil {
		return remoteReads{}, fmt.Errorf("read the server's table functions: %w", err)
	}
	catalog, err := readNameSet(ctx, session, catalogTablesQuery)
	if err != nil {
		return remoteReads{}, fmt.Errorf("read the tables of the server's catalog: %w", err)
	}
	return remoteReads{modes: modes, tableFunctions: tableFunctions, catalog: catalog}, nil
}

// readNameSet reads the names query returns, one per line.
func readNameSet(ctx context.Context, session replay.Session, query string) (map[string]bool, error) {
	var text string
	if err := session.QueryRowContext(ctx, query).Scan(&text); err != nil {
		return nil, clickhousereadfailure.Annotate(err, clickhousereadfailure.UnknownURL())
	}
	names := make(map[string]bool)
	for line := range strings.Lines(text) {
		names[strings.TrimSuffix(line, "\n")] = true
	}
	return names, nil
}
