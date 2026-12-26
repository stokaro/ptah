package dbschema_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/dburldisplay"
)

// TestConnectToDatabase_FillsTheRedactedURL pins the field a marshalled
// catalog.ServerInfo serializes under `url` to the connection it describes.
// Without this the
// exclusion of the credential-bearing URL would leave `url` empty on every
// connection, which is a different defect from the one it fixes.
func TestConnectToDatabase_FillsTheRedactedURL(t *testing.T) {
	c := qt.New(t)

	dbURL := "sqlite://" + filepath.Join(c.TempDir(), "redacted.db")
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	info := conn.Info()
	c.Assert(info.URL, qt.Equals, dbURL)
	c.Assert(info.RedactedURL, qt.Equals, dburldisplay.Format(dbURL))
	c.Assert(info.RedactedURL, qt.Not(qt.Equals), "")
}

// TestDatabaseConnection_PrintsNoCredential covers the connection itself, which
// a program logs as readily as its Info. fmt reads the fields of a struct it
// knows no method of, the description with the raw address among them.
func TestDatabaseConnection_PrintsNoCredential(t *testing.T) {
	c := qt.New(t)

	dbURL := "sqlite://" + filepath.Join(c.TempDir(), "logged.db") + "?password=s3cr%25et%2Fp%40ss+word"
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	var log bytes.Buffer
	slog.New(slog.NewTextHandler(&log, nil)).Info("connected", "conn", conn, "server", conn.Info())
	for _, printed := range []string{
		fmt.Sprintf("%v", conn), fmt.Sprintf("%+v", conn), fmt.Sprintf("%+v", conn.Info()), log.String(),
	} {
		c.Assert(printed, qt.Not(qt.Contains), "s3cr")
		c.Assert(printed, qt.Not(qt.Contains), "p%40ss")
		c.Assert(printed, qt.Contains, "logged.db?password=redacted")
	}
}

func TestDatabaseConnection_PrintsANilConnection(t *testing.T) {
	c := qt.New(t)
	var conn *dbschema.DatabaseConnection
	c.Assert(fmt.Sprintf("%+v", conn), qt.Equals, fmt.Sprintf("%+v", catalog.ServerInfo{}))
}
