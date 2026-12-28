package main

// White-box testing required: writeSchema is private to the command.
// Calling it directly lets the test inspect SQL without redirecting stdout.

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestLoadEntSchema(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder
	c.Assert(writeSchema(t.Context(), &out), qt.IsNil)
	c.Assert(out.String(), qt.Contains, "CREATE TABLE `users`")
	c.Assert(out.String(), qt.Contains, "CREATE UNIQUE INDEX `users_email_key`")
}
