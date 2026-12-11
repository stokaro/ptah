package clickhousereplay_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A run that trusts its SQL is refused a read through another server, and a
// read or a write of an object outside the dev database, while the session
// bounds a limit an overflow mode cuts: the remote user's settings profile can
// set that mode to break.
func TestSessionGuardValidate_FailurePathRemoteRead(t *testing.T) {
	const remote = `clickhouse migration replay rejects %s because the dev session bounds %s, and the read runs ` +
		`on another server under that bound, as the user the call or the cluster names, whose settings profile the ` +
		`replay did not read and can set the bound's overflow mode to break, so the statement can stop at the bound ` +
		`and keep what it has, where production runs it under the server's default and keeps every row; read from ` +
		`tables of the dev database, or remove the limits from the dev URL or from the settings profile of the ` +
		`connection's user`
	const outside = `clickhouse migration replay rejects %s because the dev session bounds %s, and an object ` +
		`outside the dev database can be a Distributed table, or a view or a Merge table over one, which reads on ` +
		`another server under that bound, as the user its cluster names, whose settings profile the replay did not ` +
		`read and can set the bound's overflow mode to break, so the statement can stop at the bound and keep what ` +
		`it has, where production runs it under the server's default and keeps every row; read from objects of the ` +
		`dev database, or remove the limits from the dev URL or from the settings profile of the connection's user`
	distinct := [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}}
	set := [][4]string{{"max_rows_in_set", "500", "0", "UInt64"}}
	tests := []struct {
		name      string
		changed   [][4]string
		statement string
		wantErr   string
	}{
		{
			name:      "a DISTINCT through remote",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM remote('127.0.0.1:9000', ptah_dev.s, 'rvs', 'pw') SETTINGS prefer_localhost_replica = 0",
			wantErr:   fmt.Sprintf(remote, "remote table function", "max_rows_in_distinct"),
		},
		{
			name:      "an IN through remoteSecure",
			changed:   set,
			statement: "INSERT INTO t SELECT x FROM remoteSecure('127.0.0.1:9440', ptah_dev.s) WHERE x IN (SELECT number FROM numbers(1000))",
			wantErr:   fmt.Sprintf(remote, "remoteSecure table function", "max_rows_in_set"),
		},
		{
			name:      "a read through cluster, upper case",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM CLUSTER('default', ptah_dev.s)",
			wantErr:   fmt.Sprintf(remote, "CLUSTER table function", "max_rows_in_distinct"),
		},
		{
			name:      "a read through clusterAllReplicas",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM clusterAllReplicas('default', ptah_dev.s)",
			wantErr:   fmt.Sprintf(remote, "clusterAllReplicas table function", "max_rows_in_distinct"),
		},
		{
			name:      "a read through a cluster function of object storage",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM s3Cluster('default', 'http://127.0.0.1:9/b/*.csv')",
			wantErr:   fmt.Sprintf(remote, "s3Cluster table function", "max_rows_in_distinct"),
		},
		{
			name:      "a table function neither list holds",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM futureRemote('127.0.0.1:9000', ptah_dev.s)",
			wantErr:   fmt.Sprintf(remote, "futureRemote table function", "max_rows_in_distinct"),
		},
		{
			name:      "a remote call in a materialized view's subquery",
			changed:   set,
			statement: "CREATE MATERIALIZED VIEW mv TO t AS SELECT x FROM s WHERE x IN (SELECT x FROM remote('127.0.0.1:9000', ptah_dev.s))",
			wantErr:   fmt.Sprintf(remote, "remote table function", "max_rows_in_set"),
		},
		{
			name:      "a Distributed table",
			changed:   distinct,
			statement: "CREATE TABLE d (x UInt64) ENGINE = Distributed(default, ptah_dev, s)",
			wantErr:   fmt.Sprintf(remote, "Distributed engine", "max_rows_in_distinct"),
		},
		{
			name:      "a Distributed table in another letter case",
			changed:   distinct,
			statement: "CREATE TABLE d (x UInt64) ENGINE = distributed(default, ptah_dev, s)",
			wantErr:   fmt.Sprintf(remote, "Distributed engine", "max_rows_in_distinct"),
		},
		{
			name:      "a materialized view whose inner table is Distributed",
			changed:   distinct,
			statement: "CREATE MATERIALIZED VIEW mv ENGINE = Distributed(default, ptah_dev, s) AS SELECT x FROM s",
			wantErr:   fmt.Sprintf(remote, "Distributed engine", "max_rows_in_distinct"),
		},
		{
			name:      "a read of a table outside the dev database",
			changed:   distinct,
			statement: "INSERT INTO t SELECT DISTINCT x FROM prod.d",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "a Merge table over another database",
			changed:   set,
			statement: "CREATE TABLE m (x UInt64) ENGINE = Merge(prod, '^d')",
			wantErr:   fmt.Sprintf(outside, `database prod outside the dev database`, "max_rows_in_set"),
		},
		{
			name:      "a Buffer table over another database, quoted",
			changed:   distinct,
			statement: "CREATE TABLE bf (x UInt64) ENGINE = Buffer('prod', 'd', 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "a Buffer table over another database, bare",
			changed:   distinct,
			statement: "CREATE TABLE bf (x UInt64) ENGINE Buffer(prod, d, 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "an Alias table of another database's table, two arguments",
			changed:   distinct,
			statement: "CREATE TABLE al ENGINE = Alias('prod', 'd')",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "an Alias table of another database's table, qualified",
			changed:   distinct,
			statement: "CREATE TABLE al ENGINE = alias(prod.d)",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "an Alias table of another database's table, as a string",
			changed:   distinct,
			statement: "CREATE TABLE al ENGINE = Alias('prod.d')",
			wantErr:   fmt.Sprintf(outside, `prod\.d outside the dev database`, "max_rows_in_distinct"),
		},
		{
			name:      "a write into another database",
			changed:   distinct,
			statement: "INSERT INTO prod.t SELECT x FROM s",
			wantErr:   fmt.Sprintf(outside, `cross-database target "prod\.t"`, "max_rows_in_distinct"),
		},
		{
			name:      "a read under limits of two modes",
			changed:   [][4]string{{"max_rows_to_read", "5", "0", "UInt64"}, {"max_rows_in_set", "500", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT x FROM remote('127.0.0.1:9000', ptah_dev.s)",
			wantErr:   fmt.Sprintf(remote, "remote table function", "max_rows_to_read, max_rows_in_set"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := sessionGuard(c, printingServer{sent: new([]string), changed: test.changed})

			err := guard.Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
		})
	}
}

// A run that trusts its SQL replays a read through another server, and an
// object outside the dev database, where the session bounds no limit an
// overflow mode cuts: with no limit, with a limit at the server's default and
// with a limit no mode cuts. A Distributed name that is not the engine is no
// remote read, and neither is a cluster function's name for a table.
func TestSessionGuardValidate_HappyPathRemoteRead(t *testing.T) {
	const remote = "INSERT INTO t SELECT DISTINCT x FROM remote('127.0.0.1:9000', ptah_dev.s, 'rvs', 'pw') SETTINGS prefer_localhost_replica = 0"
	tests := []struct {
		name      string
		changed   [][4]string
		statement string
	}{
		{name: "no limit", statement: remote},
		{name: "a limit at the default", changed: [][4]string{{"max_rows_in_distinct", "0", "0", "UInt64"}}, statement: remote},
		{name: "a limit no mode cuts", changed: [][4]string{{"max_memory_usage", "10000000000", "0", "UInt64"}}, statement: remote},
		{name: "another database under no limit", statement: "INSERT INTO t SELECT DISTINCT x FROM prod.d"},
		{
			name:      "a table called distributed under a limit",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "CREATE TABLE distributed (x UInt64) ENGINE = MergeTree ORDER BY x",
		},
		{
			name:      "a Buffer table over a table of the dev database",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "CREATE TABLE bf (x UInt64) ENGINE = Buffer(currentDatabase(), 't', 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
		},
		{
			name:      "an Alias table of a table of the dev database",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "CREATE TABLE al ENGINE = Alias(t)",
		},
		{
			name:      "an Alias table naming the dev database",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "CREATE TABLE al ENGINE = Alias('ptah_dev', 't')",
		},
		{
			name:      "an ALIAS column under a limit",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "CREATE TABLE a (x UInt64, y String ALIAS ('prod.d')) ENGINE = MergeTree ORDER BY x",
		},
		{
			name:      "a table called remote under a limit",
			changed:   [][4]string{{"max_rows_in_distinct", "500000", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT DISTINCT x FROM remote",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := sessionGuard(c, printingServer{sent: new([]string), changed: test.changed})

			err := guard.Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

			c.Assert(err, qt.IsNil)
		})
	}
}
