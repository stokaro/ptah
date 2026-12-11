package clickhousereplay

import (
	"errors"
	"strings"

	"ptah.run/core/platform"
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
// engine. Both are read as an object outside the
// dev database ([targetEngines]).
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
// that reads the dictionary fails with code 158. Parallel replicas are not
// either: a read sent to a cluster's replicas that way fails with code 191
// under the same DISTINCT and IN limits.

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
// sends a query to another server, and a name neither table function list
// holds where a table expression begins, since the guard cannot say where it
// reads.
func sendsToAnotherServer(lower string, inTableExpression bool) bool {
	if remoteTableFunctions[lower] {
		return true
	}
	if externalTableFunctions[lower] {
		return strings.HasSuffix(lower, "cluster")
	}
	return !localTableFunctions[lower] && inTableExpression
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

// outsideDevDatabase names the first object outside database that tokens
// read or write, as a run that does not trust its SQL reads them: the target
// of an INSERT, the targets of RENAME, EXCHANGE, MOVE PARTITION and a view's
// TO, and the objects [otherDatabaseObject] reads. It returns "" when there is
// none, and the error of a target it cannot read.
func outsideDevDatabase(tokens []lexer.Token, database string) (string, error) {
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
	if object := otherDatabaseObject(tokens, database); object != "" {
		return object + " outside the dev database", nil
	}
	return "", nil
}

// refuseRemoteRead refuses a statement that reads through another server, or
// reads or writes an object outside the dev database, while the session
// bounds a limit an overflow mode cuts ([cutModes]), on every run, a run that
// trusts its SQL included. A run that does not trust its SQL refuses each of
// these earlier, for where it reaches.
func refuseRemoteRead(tokens []lexer.Token, modes map[string][]string, database string) error {
	if len(modes) == 0 {
		return nil
	}
	bounded := strings.Join(boundedLimits(modes), ", ")
	if operation := remoteRead(tokens); operation != "" {
		return &replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: operation,
			Reason: "the dev session bounds " + bounded + ", and the read runs on another server under that bound, " +
				"as the user the call or the cluster names, whose settings profile the replay did not read and can " +
				"set the bound's overflow mode to break, so the statement can stop at the bound and keep what it " +
				"has, where production runs it under the server's default and keeps every row",
			Remedy: "read from tables of the dev database, or remove the limits from the dev URL or from the " +
				"settings profile of the connection's user",
		}
	}
	operation, err := outsideDevDatabase(tokens, database)
	if err != nil || operation == "" {
		return err
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: operation,
		Reason: "the dev session bounds " + bounded + ", and an object outside the dev database can be a " +
			"Distributed table, or a view or a Merge table over one, which reads on another server under that " +
			"bound, as the user its cluster names, whose settings profile the replay did not read and can set the " +
			"bound's overflow mode to break, so the statement can stop at the bound and keep what it has, where " +
			"production runs it under the server's default and keeps every row",
		Remedy: "read from objects of the dev database, or remove the limits from the dev URL or from the settings " +
			"profile of the connection's user",
	}
}
