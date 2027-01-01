package agenttarget_test

import (
	"cmp"
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agenttarget"
)

// The logins the addresses below carry. They are assembled rather than written
// inline so that no literal in this file looks like a credential.
const (
	secretLogin = "app" + ":" + "old-secret"
	oldLogin    = "app" + ":" + "old"
	newLogin    = "app" + ":" + "new"
	hostLogin   = "app" + ":" + "internal"
	firstLogin  = "v-1" + ":" + "old"
	secondLogin = "v-2" + ":" + "new"
)

// referenced is a target whose address is read again for each connection, and
// a function that changes what the reference holds.
func referenced(c *qt.C, startup string) (target *agenttarget.Target, change func(string)) {
	c.Helper()
	current := startup
	target, err := agenttarget.New(agenttarget.Config{
		Name: "app", URL: startup, Class: agentpolicy.ClassDev,
		Resolve: func() (string, error) { return current, nil },
	})
	c.Assert(err, qt.IsNil)
	return target, func(next string) { current = next }
}

// A rotated credential is used by the next connection. A secret manager may
// issue a new user together with the password, and the identity an approval is
// bound to does not move with either.
func TestTargetURL_FollowsARotatedLogin(t *testing.T) {
	for _, test := range []struct {
		name          string
		startup, next string
	}{
		{name: "password", startup: "postgres://" + oldLogin + "@db.internal/shop?sslmode=require", next: "postgres://" + newLogin + "@db.internal/shop?sslmode=require"},
		{name: "user and password", startup: "postgres://" + firstLogin + "@db.internal/shop", next: "postgres://" + secondLogin + "@db.internal/shop"},
		{name: "a password that repeats the host", startup: "postgres://" + oldLogin + "@internal/shop", next: "postgres://" + hostLogin + "@internal/shop"},
		{name: "password parameter", startup: "postgres://app@db.internal/shop?password=old", next: "postgres://app@db.internal/shop?password=new"},
		{name: "token parameter", startup: "libsql://db.internal?authToken=old&tls=1", next: "libsql://db.internal?authToken=new&tls=1"},
		{name: "SQL Server", startup: "sqlserver://" + firstLogin + "@db.internal?database=shop", next: "sqlserver://" + secondLogin + "@db.internal?database=shop"},
		{name: "a password that reads as an address", startup: "postgres://" + oldLogin + "@db.internal/shop", next: "postgres://" + hostLogin + "%40prod.internal%2Fbilling%3F@db.internal/shop"},
		{name: "MySQL URL form", startup: "mysql://" + firstLogin + "@db.internal:3306/shop?tls=true", next: "mysql://" + secondLogin + "@db.internal:3306/shop?tls=true"},
		{name: "MySQL driver form", startup: "mysql://" + oldLogin + "@tcp(db.internal:3306)/shop", next: "mysql://" + newLogin + "@tcp(db.internal:3306)/shop"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, change := referenced(c, test.startup)
			id := target.ID()

			first, err := target.URL()
			c.Assert(err, qt.IsNil)
			change(test.next)
			second, err := target.URL()

			c.Assert(err, qt.IsNil)
			c.Assert(first, qt.Equals, test.startup)
			c.Assert(second, qt.Equals, test.next)
			c.Assert(target.ID(), qt.Equals, id)
		})
	}
}

// The class and the approvals belong to the database the process was started
// with, so a reference that names another one opens nothing. The refusal prints
// neither address.
func TestTargetURL_RefusesAnotherDatabase(t *testing.T) {
	const startup = "postgres://" + secretLogin + "@db.internal:5432/shop?sslmode=require"
	for _, test := range []struct {
		name string
		next string
	}{
		{name: "another server", next: "postgres://" + secretLogin + "@prod.internal:5432/shop?sslmode=require"},
		{name: "another port", next: "postgres://" + secretLogin + "@db.internal:5433/shop?sslmode=require"},
		{name: "another database", next: "postgres://" + secretLogin + "@db.internal:5432/billing?sslmode=require"},
		{name: "a parameter that moves the connection", next: "postgres://" + secretLogin + "@db.internal:5432/shop?sslmode=require&host=prod.internal"},
		{name: "a weaker connection", next: "postgres://" + secretLogin + "@db.internal:5432/shop?sslmode=disable"},
		{name: "another engine", next: "mysql://" + secretLogin + "@db.internal:5432/shop?sslmode=require"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, change := referenced(c, startup)
			change(test.next)

			address, err := target.URL()

			c.Assert(err, qt.ErrorIs, agenttarget.ErrMoved)
			c.Assert(err, qt.ErrorMatches, `database target "app": the address no longer names the database .*; restart it to use another one`)
			c.Assert(address, qt.Equals, "")
		})
	}
}

// The rewritten address opens another database and carries the startup address
// where a reader of text looks for the end of the login. Every dialect refuses
// each form.
func TestTargetURL_RefusesAnAddressHiddenBehindALogin(t *testing.T) {
	const moved = secretLogin + "@prod.internal:5432/billing"
	forms := []struct {
		name string
		next string
	}{
		{name: "a fragment", next: moved + "?a=b#@db.internal:5432/shop"},
		{name: "a path", next: moved + "/@db.internal:5432/shop"},
		{name: "a parameter without a value", next: moved + "?a&b@db.internal:5432/shop"},
		{name: "a password parameter", next: moved + "?password=x@db.internal:5432/shop"},
		{name: "a password parameter with an encoded tail", next: moved + "?password=x%40db.internal:5432/shop"},
		{name: "the driver form", next: secretLogin + "@tcp(prod.internal:5432)/billing"},
		{name: "the driver form before a fragment", next: secretLogin + "@tcp(prod.internal:5432)/billing?a=b#@db.internal:5432/shop"},
		{name: "a database parameter", next: secretLogin + "@db.internal:5432/shop?database=billing"},
		{name: "a dbname parameter", next: secretLogin + "@db.internal:5432/shop?dbname=billing"},
		{name: "a host parameter", next: secretLogin + "@db.internal:5432/shop?host=prod.internal"},
	}
	for _, scheme := range []string{
		"postgres", "cockroachdb", "yugabytedb", "mysql", "mariadb", "sqlserver", "clickhouse", "oracle", "libsql", "ydb",
	} {
		for _, form := range forms {
			t.Run(scheme+"/"+form.name, func(t *testing.T) {
				c := qt.New(t)
				target, change := referenced(c, scheme+"://"+secretLogin+"@db.internal:5432/shop")
				change(scheme + "://" + form.next)

				_, err := target.URL()

				c.Assert(err, qt.ErrorIs, agenttarget.ErrMoved)
			})
		}
	}
}

func TestTargetURL_RefusesAnotherDatabaseOfTheStartupAddress(t *testing.T) {
	for _, test := range []struct {
		name          string
		startup, next string
	}{
		{
			// pgx ends the login at the first "@" and reads two hosts.
			name:    "a PostgreSQL host inside the password",
			startup: "postgres://" + secretLogin + "@db.internal:5432/shop",
			next:    "postgres://" + secretLogin + "@prod.internal:5432,@db.internal:5432/shop",
		},
		{
			name:    "a PostgreSQL host inside a password parameter",
			startup: "postgres://db.internal?password=old",
			next:    "postgres://db.internal?password=x@prod.internal/billing",
		},
		{
			name:    "the user a PostgreSQL address without a database names it by",
			startup: "postgres://" + firstLogin + "@db.internal:5432",
			next:    "postgres://" + secondLogin + "@db.internal:5432",
		},
		{
			name:    "the user whose schema an Oracle connection reads",
			startup: "oracle://" + firstLogin + "@db.internal:1521/FREEPDB1",
			next:    "oracle://" + secondLogin + "@db.internal:1521/FREEPDB1",
		},
		{
			name:    "the account of a whole MySQL server",
			startup: "mysql://" + firstLogin + "@db.internal:3306/",
			next:    "mysql://" + secondLogin + "@db.internal:3306/",
		},
		{
			name:    "the MySQL driver form",
			startup: "mysql://" + secretLogin + "@tcp(db.internal:3306)/shop",
			next:    "mysql://" + secretLogin + "@tcp(prod.internal:3306)/billing?a=%40tcp(db.internal:3306)%2Fshop",
		},
		{
			name:    "the keyspace of an engine a provider serves",
			startup: "fixture://" + secretLogin + "@db.internal:5432/shop?keyspace=a",
			next:    "fixture://" + secretLogin + "@db.internal:5432/shop?keyspace=billing",
		},
		{
			name:    "the file of a client key",
			startup: "postgres://" + secretLogin + "@db.internal/shop?sslkey=/run/a.key",
			next:    "postgres://" + secretLogin + "@db.internal/shop?sslkey=/run/b.key",
		},
		{
			name:    "a space written in two ways PostgreSQL tells apart",
			startup: "postgres://" + secretLogin + "@db.internal?dbname=a%20b",
			next:    "postgres://" + secretLogin + "@db.internal?dbname=a+b",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, change := referenced(c, test.startup)
			change(test.next)

			_, err := target.URL()

			c.Assert(err, qt.ErrorIs, agenttarget.ErrMoved)
		})
	}
}

// A new password in an address with a raw "@" or "#" is refused like another
// database, so the refusal names the character. The address at startup can be the
// one that holds it, in a parameter as well as in the login.
func TestTargetURL_NamesARawCharacterThatHidesTheLogin(t *testing.T) {
	const hint = `database target "app": the address no longer names the database .*; a raw @ or # in the address can be the cause too, .* write it as %40 or %23`
	for _, test := range []struct {
		name          string
		startup, next string
	}{
		{
			name:    "a parameter of both addresses",
			startup: "postgres://" + oldLogin + "@db.internal/shop?application_name=me@host",
			next:    "postgres://" + newLogin + "@db.internal/shop?application_name=me@host",
		},
		{
			name:    "the new password",
			startup: "sqlserver://" + oldLogin + "@db.internal?database=shop",
			next:    "sqlserver://" + newLogin + "@1@db.internal?database=shop",
		},
		{
			name:    "a number sign in the new password",
			startup: "postgres://" + oldLogin + "@db.internal/shop",
			next:    "postgres://" + newLogin + "#1@db.internal/shop",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, change := referenced(c, test.startup)
			change(test.next)

			_, err := target.URL()

			c.Assert(err, qt.ErrorIs, agenttarget.ErrMoved)
			c.Assert(err, qt.ErrorMatches, hint)
		})
	}
}

// pgx reads an address by a grammar of its own. Whatever the reference is
// rewritten to, an address the target accepts opens the startup database.
func FuzzTargetURL_AcceptsOnlyTheStartupDatabase(f *testing.F) {
	for _, login := range []string{"app:new@", "app:x%40y@", "app:a@b@", "", "app:x/", "app?password=", "app#@"} {
		for _, tail := range []string{"", "?password=new", "?password=x@prod/billing", "?sslmode=disable", "#@prod/billing", "/@prod", ",prod/billing"} {
			f.Add(login, tail)
		}
	}
	f.Fuzz(func(t *testing.T, login, tail string) {
		c := qt.New(t)
		for _, rest := range []string{"db.internal:5432/shop", "db.internal"} {
			startup := "postgres://" + oldLogin + "@" + rest
			target, change := referenced(c, startup)
			change("postgres://" + login + rest + tail)

			address, err := target.URL()

			// A refused address opens nothing, which reads here as the empty one.
			c.Assert(opensAnother(startup, address), qt.IsFalse, qt.Commentf("%q opens another database: %v", address, err))
		}
	})
}

// opensAnother reports whether pgx would open another database through address
// than through startup. An address it refuses opens none.
func opensAnother(startup, address string) bool {
	if address == "" {
		return false
	}
	want, wantErr := pgconn.ParseConfig(startup)
	got, gotErr := pgconn.ParseConfig(address)
	if wantErr != nil || gotErr != nil {
		return false
	}
	return openedDatabase(want) != openedDatabase(got)
}

// openedDatabase is the servers and the database config opens, which is called
// after the user when the address names none.
func openedDatabase(config *pgconn.Config) string {
	opened := fmt.Sprintf("%s:%d/%s", config.Host, config.Port, cmp.Or(config.Database, config.User))
	for _, fallback := range config.Fallbacks {
		opened += fmt.Sprintf(",%s:%d", fallback.Host, fallback.Port)
	}
	return opened
}

func TestTargetURL_ReportsAReferenceThatCannotBeRead(t *testing.T) {
	c := qt.New(t)
	gone := errors.New("read credential file /run/secrets/url: no such file")
	target, err := agenttarget.New(agenttarget.Config{
		Name: "app", URL: "postgres://" + secretLogin + "@db.internal/shop", Class: agentpolicy.ClassDev,
		Resolve: func() (string, error) { return "", gone },
	})
	c.Assert(err, qt.IsNil)

	_, err = target.URL()

	c.Assert(err, qt.ErrorIs, gone)
	c.Assert(err, qt.ErrorMatches, `read the address of database target "app": .*`)
}
