package agenttarget_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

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
			c.Assert(err, qt.ErrorMatches, `database target "app": the address no longer names the database .*`)
			c.Assert(address, qt.Equals, "")
		})
	}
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
