package mysqlconnect_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/connector"
	"ptah.run/internal/connector/mysqlconnect"
	"ptah.run/internal/sqlmode"
)

// carriedFunction is a routine a plan creates under the mode it carries.
const carriedFunction = "CREATE FUNCTION f() RETURNS tinyint DETERMINISTIC RETURN 200"

// setMode is the statement the window sets the session's sql_mode with, and
// the mode it binds.
func setMode(mode string) connector.SessionStatement {
	return connector.SessionStatement{SQL: "SET SESSION sql_mode = ?", Args: []any{mode}}
}

// windowStep is one statement a plan sends through the window, and the
// settings the window runs it between.
type windowStep struct {
	statement string
	want      *connector.StoredSettings
}

// The window gives a definition the session's own mode, except the one after
// a carried mode, which the plan set for the object it creates. The restore
// ends the carried mode, and the next definition takes the session's own mode
// again.
func TestKeepStoredValues_CarriedModeHappyPath(t *testing.T) {
	ownAround := &connector.StoredSettings{Own: setMode("NO_ENGINE_SUBSTITUTION"), Window: setMode("NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES")}
	tests := []struct {
		name    string
		session reportedSession
		steps   []windowStep
	}{
		{name: "a loose session", session: reportedSession{sqlMode: "NO_ENGINE_SUBSTITUTION", version: "8.4.13", charset: "utf8mb4"},
			steps: []windowStep{
				{statement: carriedFunction, want: ownAround},
				{statement: sqlmode.SaveStatement},
				{statement: sqlmode.CarriedStatement("'ALLOW_INVALID_DATES'")},
				{statement: carriedFunction},
				{statement: sqlmode.RestoreStatement},
				{statement: carriedFunction, want: ownAround},
			}},
		{name: "a loose session reading double quotes as names",
			session: reportedSession{sqlMode: "ANSI_QUOTES", version: "11.8.9-MariaDB", charset: "utf8mb4"},
			steps: []windowStep{
				{statement: sqlmode.CarriedStatement("''"), want: &connector.StoredSettings{Window: setMode("ANSI_QUOTES")}},
				{statement: carriedFunction},
				{statement: sqlmode.RestoreStatement},
				{statement: carriedFunction, want: &connector.StoredSettings{Own: setMode("ANSI_QUOTES"), Window: setMode("ANSI_QUOTES,STRICT_ALL_TABLES")}},
			}},
		{name: "a strict session reading a backslash as the character",
			session: reportedSession{sqlMode: "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", version: "8.4.13", charset: "latin1"},
			steps: []windowStep{
				{statement: carriedFunction},
				{statement: sqlmode.CarriedStatement("'NO_ENGINE_SUBSTITUTION'"),
					want: &connector.StoredSettings{Window: setMode("NO_ENGINE_SUBSTITUTION,NO_BACKSLASH_ESCAPES")}},
				{statement: carriedFunction},
				{statement: sqlmode.RestoreStatement},
				{statement: "CREATE DEFINER=`a` /*!99999 TRIGGER */ FUNCTION f() RETURNS int RETURN 1"},
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session, _ := fakeSession(c, test.session)
			window, err := mysqlconnect.Service{}.KeepStoredValues(c.Context(), session)
			c.Assert(err, qt.IsNil)

			for index, step := range test.steps {
				settings, err := window.StoredWith(step.statement)

				c.Assert(err, qt.IsNil, qt.Commentf("step %d", index+1))
				c.Assert(settings, qt.DeepEquals, step.want, qt.Commentf("step %d", index+1))
			}
		})
	}
}

// Reading a batch before it is sent records nothing: a definition the
// window is asked about after the carried mode was only read still takes the
// session's own mode.
func TestKeepStoredValues_ReadRecordsNoCarriedMode(t *testing.T) {
	c := qt.New(t)
	session, _ := fakeSession(c, reportedSession{sqlMode: "NO_ENGINE_SUBSTITUTION", version: "8.4.13", charset: "utf8mb4"})
	window, err := mysqlconnect.Service{}.KeepStoredValues(c.Context(), session)
	c.Assert(err, qt.IsNil)

	c.Assert(window.Read(sqlmode.CarriedStatement("'ALLOW_INVALID_DATES'")), qt.IsNil)
	settings, err := window.StoredWith(carriedFunction)

	c.Assert(err, qt.IsNil)
	c.Assert(settings, qt.DeepEquals, &connector.StoredSettings{
		Own: setMode("NO_ENGINE_SUBSTITUTION"), Window: setMode("NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES"),
	})
}

// A SET that names sql_mode in another shape, from a variable or with a
// second assignment, ends the carried mode: the window does not read the mode
// it sets, so the next definition takes the session's own mode.
func TestKeepStoredValues_OtherModeShapesEndTheCarriedMode(t *testing.T) {
	for _, statement := range []string{
		"SET SESSION sql_mode = @saved",
		"SET sql_mode = 'ALLOW_INVALID_DATES'",
		"SET SESSION sql_mode = 'ALLOW_INVALID_DATES', autocommit = 1",
		"SET @@SESSION.sql_mode = 'ALLOW_INVALID_DATES'",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			session, _ := fakeSession(c, reportedSession{sqlMode: "NO_ENGINE_SUBSTITUTION", version: "8.4.13", charset: "utf8mb4"})
			window, err := mysqlconnect.Service{}.KeepStoredValues(c.Context(), session)
			c.Assert(err, qt.IsNil)
			_, err = window.StoredWith(sqlmode.CarriedStatement("'ALLOW_INVALID_DATES'"))
			c.Assert(err, qt.IsNil)

			ended, err := window.StoredWith(statement)
			c.Assert(err, qt.IsNil)
			c.Assert(ended, qt.IsNil)
			settings, err := window.StoredWith(carriedFunction)

			c.Assert(err, qt.IsNil)
			c.Assert(settings, qt.DeepEquals, &connector.StoredSettings{
				Own: setMode("NO_ENGINE_SUBSTITUTION"), Window: setMode("NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES"),
			})
		})
	}
}
