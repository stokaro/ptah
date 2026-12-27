package seeder_test

import (
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/dataext"
	"ptah.run/migration/seeder"
)

// A seed service reports a key conflict by wrapping dataext.ErrKeyConflict,
// which is what an idempotent run tolerates whatever the engine's own error
// says.
func TestIsConflictError_KeyConflictFromASeedService(t *testing.T) {
	c := qt.New(t)
	wrapped := fmt.Errorf("apply seed 002_more.dev.sql: %w", fmt.Errorf("%w: provider seed outcome is KEY_CONFLICT", dataext.ErrKeyConflict))
	c.Assert(seeder.IsConflictError(wrapped), qt.IsTrue)
	c.Assert(seeder.IsConflictError(errors.New("apply seed 002_more.dev.sql: the provider applied nothing of the file")), qt.IsFalse)
}

func TestIsConflictError_DriverCodeDecides(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want bool
	}{
		{"missing column", fmt.Errorf("%w\\nSQL: INSERT ... ON DUPLICATE KEY UPDATE name=VALUES(name)", &mysql.MySQLError{Number: 1054}), false},
		{"foreign key", &pgconn.PgError{Code: "42830", Message: "there is no unique constraint matching given keys"}, false},
		{"duplicate row", &mysql.MySQLError{Number: 1062}, true},
		{"unique violation", &pgconn.PgError{Code: "23505"}, true},
	} {
		t.Run(tt.name, func(t *testing.T) { c := qt.New(t); c.Assert(seeder.IsConflictError(tt.err), qt.Equals, tt.want) })
	}
}
