package onlineddl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/onlineddl"
)

func TestParseDatabaseURL_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want onlineddl.DSN
	}{
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name: "plain mysql url",
			url:  "mysql://app:secret@db.internal:3307/shop",
			want: onlineddl.DSN{Host: "db.internal", Port: "3307", User: "app", Password: "secret", Database: "shop"},
		},
		{
			name: "tcp form",
			url:  "mysql://app:secret@tcp(127.0.0.1:3310)/shop",
			want: onlineddl.DSN{Host: "127.0.0.1", Port: "3310", User: "app", Password: "secret", Database: "shop"},
		},
		{
			// The @tcp() form is handed to go-sql-driver verbatim, which does
			// not percent-decode, so ptah connects with the literal value —
			// the tool must receive the same literal, not a decoded one.
			name: "tcp form is not percent-decoded",
			url:  "mysql://app:p%40ss@tcp(db:3306)/shop",
			want: onlineddl.DSN{Host: "db", Port: "3306", User: "app", Password: "p%40ss", Database: "shop"},
		},
		{
			name: "tcp form with query params",
			url:  "mariadb://root:pw@tcp(127.0.0.1:3307)/inventory?parseTime=true",
			want: onlineddl.DSN{Host: "127.0.0.1", Port: "3307", User: "root", Password: "pw", Database: "inventory"},
		},
		{
			name: "mariadb scheme with defaults",
			url:  "mariadb://root@localhost/inventory",
			want: onlineddl.DSN{Host: "localhost", Port: "3306", User: "root", Database: "inventory"},
		},
		// The scheme is the one ptah connects with, so a spelling the
		// connector takes and this parser did not would hand the tool `maria`
		// as the user and `//root:pw` as the password.
		{
			name: "maria scheme tcp form",
			url:  "maria://root:pw@tcp(127.0.0.1:3307)/inventory",
			want: onlineddl.DSN{Host: "127.0.0.1", Port: "3307", User: "root", Password: "pw", Database: "inventory"},
		},
		{
			name: "upper-case scheme tcp form",
			url:  "MARIADB://root:pw@tcp(127.0.0.1:3307)/inventory",
			want: onlineddl.DSN{Host: "127.0.0.1", Port: "3307", User: "root", Password: "pw", Database: "inventory"},
		},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name: "maria scheme url form",
			url:  "maria://root:pw@db:3307/inventory",
			want: onlineddl.DSN{Host: "db", Port: "3307", User: "root", Password: "pw", Database: "inventory"},
		},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name: "url-encoded password",
			url:  "mysql://app:p%40ss%2Fword@db:3306/shop",
			want: onlineddl.DSN{Host: "db", Port: "3306", User: "app", Password: "p@ss/word", Database: "shop"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			dsn, err := onlineddl.ParseDatabaseURL(tt.url)
			c.Assert(err, qt.IsNil)
			c.Assert(dsn, qt.DeepEquals, tt.want)
		})
	}
}

func TestParseDatabaseURL_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		wantErr string
	}{
		{
			name:    "a client certificate",
			url:     "mysql://app@db:3306/shop?ssl-ca=ca.pem&ssl-cert=cert.pem&ssl-key=key.pem",
			wantErr: ".*online-DDL tools.*client certificate.*",
		},
		{
			name:    "a client certificate without verification",
			url:     "mysql://app@db:3306/shop?ssl-mode=REQUIRED&ssl-cert=cert.pem&ssl-key=key.pem",
			wantErr: ".*online-DDL tools.*client certificate.*",
		},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name:    "missing database name",
			url:     "mysql://app:secret@db:3306/",
			wantErr: ".*no database name.*",
		},
		// A socket path handed to either tool as a host would reach some other
		// server or none. Read from the path, the socket URL below would hand
		// gh-ost a database called run/mysqld/mysqld.sock instead.
		{
			name:    "a socket URL",
			url:     "mysql+unix://app:secret@/run/mysqld/mysqld.sock?database=shop",
			wantErr: "database URL reaches the server through a Unix socket; online-DDL tools are given a TCP host and port",
		},
		{
			name:    "the driver's socket form",
			url:     "mariadb://app:secret@unix(/run/mysqld/mysqld.sock)/shop",
			wantErr: "database URL reaches the server through a Unix socket; online-DDL tools are given a TCP host and port",
		},
		{
			name:    "a URL of another dialect",
			url:     "postgres://app@db/shop",
			wantErr: "failed to parse database URL: not a MySQL or MariaDB URL",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			dsn, err := onlineddl.ParseDatabaseURL(tt.url)
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			c.Assert(dsn, qt.DeepEquals, onlineddl.DSN{})
		})
	}
}

func TestParseDatabaseURL_ErrorNeverEchoesCredentials(t *testing.T) {
	c := qt.New(t)

	_, err := onlineddl.ParseDatabaseURL("mysql://app:supersecret@db:3306/")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "supersecret")
}
