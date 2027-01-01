package migrator

// White-box testing required: these tests verify the raw Atlas txtar section
// model, internal check-group directives, and driver scalar normalization,
// which are not observable through exported parser state.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/migration/migrationfile"
)

func TestParseAtlasTxtarSQLCapturesChecksSection(t *testing.T) {
	c := qt.New(t)

	parsed, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- checks.sql --
SELECT NOT EXISTS (SELECT * FROM users);

-- migration.sql --
ALTER TABLE users ADD COLUMN email TEXT;
`)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(parsed.CheckFiles, qt.HasLen, 1)
	c.Assert(parsed.CheckFiles[0].Name, qt.Equals, "checks.sql")
	c.Assert(parsed.CheckFiles[0].SQL, qt.Contains, "SELECT NOT EXISTS")
	c.Assert(parsed.MigrationSQL, qt.Contains, "ALTER TABLE users")
}

func TestParseAtlasTxtarSQLCapturesNamedChecksInArchiveOrder(t *testing.T) {
	c := qt.New(t)

	parsed, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- checks/users.sql --
SELECT 1;

-- checks/roles.sql --
SELECT 2;

-- migration.sql --
SELECT 3;
`)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(parsed.CheckFiles, qt.HasLen, 2)
	c.Assert(parsed.CheckFiles[0].Name, qt.Equals, "checks/users.sql")
	c.Assert(parsed.CheckFiles[0].SQL, qt.Equals, "SELECT 1;\n\n")
	c.Assert(parsed.CheckFiles[1].Name, qt.Equals, "checks/roles.sql")
	c.Assert(parsed.CheckFiles[1].SQL, qt.Equals, "SELECT 2;\n\n")
}

func TestParseAtlasTxtarSQLRejectsDuplicateChecksSection(t *testing.T) {
	c := qt.New(t)

	_, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- checks.sql --
SELECT 1;

-- checks.sql --
SELECT 2;

-- migration.sql --
SELECT 3;
`)
	c.Assert(ok, qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, `invalid Atlas txtar migration 20240305171146_seed.sql: duplicate checks.sql section`)
}

func TestParseAtlasTxtarChecks(t *testing.T) {
	c := qt.New(t)

	checks := parseAtlasTxtarChecks("checks.sql", `-- users must be empty
SELECT NOT EXISTS (SELECT * FROM users);
SELECT count(*) = 0 FROM posts;
`, platform.Postgres)

	c.Assert(checks, qt.HasLen, 2)
	c.Assert(checks[0].Name, qt.Equals, "checks.sql#1")
	// Preserve comments because MySQL/MariaDB executable comments affect SQL
	// semantics. Only the trailing terminator is dropped for driver portability.
	c.Assert(checks[0].Assert, qt.Equals, "-- users must be empty\nSELECT NOT EXISTS (SELECT * FROM users)")
	c.Assert(checks[0].OnFail, qt.Equals, OnFailAbort)
	c.Assert(checks[1].Name, qt.Equals, "checks.sql#2")
	c.Assert(checks[1].Assert, qt.Equals, "SELECT count(*) = 0 FROM posts")
}

func TestParseAtlasTxtarChecks_MySQLBackslashEscaping(t *testing.T) {
	c := qt.New(t)

	checks := parseAtlasTxtarChecks("checks/escaped.sql", `SELECT '\''; SELECT 2;`, platform.MySQL)

	c.Assert(checks, qt.HasLen, 2)
	c.Assert(checks[0].Name, qt.Equals, "checks/escaped.sql#1")
	c.Assert(checks[0].Assert, qt.Equals, `SELECT '\''`)
	c.Assert(checks[1].Assert, qt.Equals, "SELECT 2")
}

func TestParseAtlasTxtarChecks_PostgresEscapeString(t *testing.T) {
	c := qt.New(t)

	checks := parseAtlasTxtarChecks("checks/escaped.sql", `SELECT E'it\'s; safe'; SELECT 2;`, platform.Postgres)

	c.Assert(checks, qt.HasLen, 2)
	c.Assert(checks[0].Assert, qt.Equals, `SELECT E'it\'s; safe'`)
	c.Assert(checks[1].Assert, qt.Equals, "SELECT 2")
}

func TestParseAtlasTxtarChecks_MySQLSemanticComments(t *testing.T) {
	c := qt.New(t)

	checks := parseAtlasTxtarChecks("checks/comments.sql", `SELECT 0 /*! + 1 */; SELECT -1--1;`, platform.MySQL)

	c.Assert(checks, qt.HasLen, 2)
	c.Assert(checks[0].Assert, qt.Equals, "SELECT 0 /*! + 1 */")
	c.Assert(checks[1].Assert, qt.Equals, "SELECT -1--1")
}

func TestParseAtlasTxtarChecksEmptySection(t *testing.T) {
	c := qt.New(t)

	c.Assert(parseAtlasTxtarChecks("checks.sql", "", platform.Postgres), qt.HasLen, 0)
	c.Assert(parseAtlasTxtarChecks("checks.sql", "-- comments only\n", platform.Postgres), qt.HasLen, 0)
}

func TestAtlasCheckFileMode(t *testing.T) {
	c := qt.New(t)

	c.Assert(atlasCheckFileMode("-- atlas:assert oneof\nSELECT 0;\nSELECT 1;\n", platform.Postgres), qt.Equals, checkGroupOneOf)
	c.Assert(atlasCheckFileMode("-- atlas:assert DS102\nSELECT 1;\n", platform.Postgres), qt.Equals, checkGroupAll)
	c.Assert(atlasCheckFileMode("SELECT 1;\n-- atlas:assert oneof\nSELECT 0;\n", platform.Postgres), qt.Equals, checkGroupAll)
}

// Oracle is in the list through a translation rather than through its
// driver: go-ora refuses a read-only BeginTx, so
// dbschema.WithIsolatedQuerySession carries the request to the server as SET
// TRANSACTION READ ONLY. Asking for it here is what makes that translation
// run.
func TestCheckTransactionOptions_ReadOnlyDialects(t *testing.T) {
	dialects := []string{
		platform.Postgres,
		platform.CockroachDB,
		platform.YugabyteDB,
		platform.MySQL,
		platform.MariaDB,
		platform.Oracle,
	}

	for _, dialect := range dialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(checkTransactionOptions(dialect).ReadOnly, qt.IsTrue)
		})
	}
}

func TestValidateCheckAssertion_Accepted(t *testing.T) {
	tests := []struct {
		name          string
		assertion     string
		dialect       string
		serverVersion string
	}{
		{name: "MySQL whole executable comment", assertion: "/*! SELECT 1 */", dialect: platform.MySQL, serverVersion: "8.4.6"},
		{name: "MariaDB whole executable comment", assertion: "/*M! SELECT 1 */", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB"},
		{name: "MySQL ignores MariaDB comment", assertion: "/*M! DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "8.4.6"},
		{name: "MariaDB ignores MySQL 50700 comment", assertion: "/*!50700 DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB"},
		{name: "MySQL guard above the server version", assertion: "/*!99999 DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "8.4.6"},
		// A guard is "above the server" relative to a server, never in the
		// abstract. 99999 was once treated as unreachable; MySQL 26.7.0 encodes
		// as 260700 and walked straight past it, which is what turned the
		// integration fixture that hard-coded it into the #791 failure. Staying
		// inert on a 26.x server takes six digits, so this row also pins that a
		// guard wider than five digits is still read as a guard.
		{name: "MySQL six-digit guard above a 26.x server", assertion: "/*!260701 DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "26.7.0"},
		// MariaDB ignores the whole 50700..99999 MySQL band whatever its own
		// version is, so — unlike MySQL — 99999 is permanently inert there.
		// Measured on mariadb:10.11 and mariadb:12, which is why the #108 bump
		// does not disturb this row.
		{name: "MariaDB 12 ignores the 99999 MySQL band", assertion: "/*!99999 DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "12.3.2-MariaDB"},
		{name: "MariaDB guard above the server version", assertion: "/*!120303 DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "12.3.2-MariaDB"},
		{name: "MySQL short numeric prefix is SQL", assertion: "SELECT /*!1234 + 1 */ = 1235", dialect: platform.MySQL, serverVersion: "8.4.6"},
		{name: "MariaDB short numeric prefix is SQL", assertion: "SELECT /*!1234 + 1 */ = 1235", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(validateCheckAssertionStatically(test.assertion, test.dialect, test.serverVersion), qt.IsNil)
		})
	}
}

func TestValidateCheckAssertion_Rejected(t *testing.T) {
	tests := []struct {
		name          string
		assertion     string
		dialect       string
		serverVersion string
		wantErr       string
	}{
		{name: "MySQL 8.0 reads five digits and treats the sixth as SQL", assertion: "/*!500009 SELECT 1 */ SELECT 1", dialect: platform.MySQL, serverVersion: "8.0.46", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MariaDB caps a guard at six digits", assertion: "/*M!1000009 SELECT 1 */ SELECT 1", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MySQL executable DELETE", assertion: "/*! DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "8.4.6", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MariaDB executable DELETE", assertion: "/*M! DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MariaDB pre-50700 executable DELETE", assertion: "/*!50699 DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MySQL current version guard", assertion: "/*!80000 DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "8.4.6", wantErr: "check assertion must be a read-only SELECT statement"},
		// The #791 failure, transcribed away from a database. The literal is
		// unchanged from the fixture that broke; only the server moved. Both
		// rows are the pair the boundary is made of: at the server version the
		// guard is live, and it stays live for every version above it.
		{name: "MySQL 99999 guard is live on a 26.x server", assertion: "/*!99999 DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "26.7.0", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MySQL guard exactly at the server version", assertion: "/*!260700 DELETE FROM users */ SELECT 1", dialect: platform.MySQL, serverVersion: "26.7.0", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MariaDB guard exactly at the server version", assertion: "/*!120302 DELETE FROM users */ SELECT 1", dialect: platform.MariaDB, serverVersion: "12.3.2-MariaDB", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "multiple statements inside executable comment", assertion: "/*! SELECT 1; COMMIT; DROP TABLE users */", dialect: platform.MySQL, serverVersion: "8.4.6", wantErr: "check assertion must be one read-only SELECT statement, got 3 statements"},
		{name: "MySQL numeric body is not SELECT", assertion: "/*!1234 SELECT 1 */", dialect: platform.MySQL, serverVersion: "8.4.6", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "MariaDB numeric body is not SELECT", assertion: "/*M!1234 SELECT 1 */", dialect: platform.MariaDB, serverVersion: "10.11.14-MariaDB", wantErr: "check assertion must be a read-only SELECT statement"},
		{name: "unparseable server version", assertion: "/*!80000 SELECT 1 */", dialect: platform.MySQL, serverVersion: "development", wantErr: `check assertion cannot evaluate executable-comment guard against server version "development"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(validateCheckAssertionStatically(test.assertion, test.dialect, test.serverVersion), qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestContainsIdentifierSequence_SQLServerNextValueFor(t *testing.T) {
	statements := []string{
		"SELECT NEXT VALUE FOR dbo.order_sequence",
		"SELECT next /* sequence */ value\nfor dbo.order_sequence",
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(
				containsIdentifierSequence(statement, platform.SQLServer, "NEXT", "VALUE", "FOR"),
				qt.IsTrue,
			)
		})
	}
}

func TestContainsIdentifierSequence_IgnoresNonCodeAndBrokenSequences(t *testing.T) {
	statements := []string{
		"SELECT 'NEXT VALUE FOR dbo.order_sequence'",
		"SELECT 1 -- NEXT VALUE FOR dbo.order_sequence",
		"SELECT NEXT + VALUE + FOR FROM counters",
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(
				containsIdentifierSequence(statement, platform.SQLServer, "NEXT", "VALUE", "FOR"),
				qt.IsFalse,
			)
		})
	}
}

// A driver returns a result in the form it likes: a decimal arrives as text from
// MySQL and PostgreSQL, and a text column as bytes. These are the results that
// hold.
func TestAssertionPassed_HoldingResults(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{name: "int", value: int(1)},
		{name: "int8", value: int8(1)},
		{name: "int16", value: int16(1)},
		{name: "int32", value: int32(1)},
		{name: "int64", value: int64(1)},
		{name: "uint", value: uint(1)},
		{name: "uint8", value: uint8(1)},
		{name: "uint16", value: uint16(1)},
		{name: "uint32", value: uint32(1)},
		{name: "uint64", value: uint64(1)},
		{name: "float32", value: float32(1)},
		{name: "float64", value: float64(1)},
		{name: "a boolean", value: true},
		{name: "the word t", value: "T"},
		{name: "the word true", value: "True"},
		{name: "the word y", value: "Y"},
		{name: "the word yes", value: "yEs"},
		{name: "the word yes as bytes", value: []byte("YES")},
		{name: "a word with spaces around it", value: " true\n"},
		{name: "the digit one", value: "1"},
		{name: "a decimal as text", value: "2.00"},
		{name: "a decimal as bytes", value: []byte("2.00")},
		{name: "a negative decimal", value: "-0.50"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(assertionPassed(test.value), qt.IsTrue)
		})
	}
}

// A result that is false, zero or not readable as either does not hold. A MySQL
// BIT(1) that stores 1 arrives as the byte 0x01, which is no word and no number.
func TestAssertionPassed_ResultsThatDoNotHold(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{name: "int", value: int(0)},
		{name: "int8", value: int8(0)},
		{name: "int16", value: int16(0)},
		{name: "int32", value: int32(0)},
		{name: "int64", value: int64(0)},
		{name: "uint", value: uint(0)},
		{name: "uint8", value: uint8(0)},
		{name: "uint16", value: uint16(0)},
		{name: "uint32", value: uint32(0)},
		{name: "uint64", value: uint64(0)},
		{name: "float32", value: float32(0)},
		{name: "float64", value: float64(0)},
		{name: "a boolean", value: false},
		{name: "a null", value: nil},
		{name: "the word f", value: "F"},
		{name: "the word false", value: "False"},
		{name: "the word n", value: "N"},
		{name: "the word no", value: "nO"},
		{name: "the word no as bytes", value: []byte("NO")},
		{name: "the digit zero", value: "0"},
		{name: "a zero decimal as text", value: "0.00"},
		{name: "a zero decimal as bytes", value: []byte("0.00")},
		{name: "a negative zero decimal", value: "-0.00"},
		{name: "an empty text", value: ""},
		{name: "spaces", value: "  "},
		{name: "no bytes", value: make([]byte, 0)},
		{name: "another word", value: "maybe"},
		{name: "a set bit", value: []byte{0x01}},
		{name: "a type no driver maps to a scalar", value: struct{}{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(assertionPassed(test.value), qt.IsFalse)
		})
	}
}
