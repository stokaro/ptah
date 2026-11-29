package sqlschema_test

import (
	"math"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// A bigint sequence with the default range has the most negative 64-bit value
// as its MINVALUE, which is how `ptah db read` writes one SQL Server holds. It
// has no positive counterpart, so it reads only when the digits are parsed
// with their sign. The other bounds of the range read as written.
func TestRead_SequenceBounds_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, source string
		wantMin, wantMax      int64
	}{
		{
			name: "SQL Server, the bigint range", dialect: platform.SQLServer,
			source:  "CREATE SEQUENCE dbo.s AS bigint START WITH 1 INCREMENT BY 1 MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807;",
			wantMin: math.MinInt64, wantMax: math.MaxInt64,
		},
		{
			name: "PostgreSQL, the bigint range", dialect: platform.Postgres,
			source:  "CREATE SEQUENCE s AS bigint MINVALUE -9223372036854775808 MAXVALUE +9223372036854775807;",
			wantMin: math.MinInt64, wantMax: math.MaxInt64,
		},
		{
			name: "SQL Server, a small negative range", dialect: platform.SQLServer,
			source:  "CREATE SEQUENCE dbo.s AS int MINVALUE -10 MAXVALUE -1 INCREMENT BY -1 START WITH -1;",
			wantMin: -10, wantMax: -1,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.source), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Sequences, qt.HasLen, 1)
			c.Assert(database.Sequences[0].MinValue, qt.DeepEquals, new(row.wantMin))
			c.Assert(database.Sequences[0].MaxValue, qt.DeepEquals, new(row.wantMax))
		})
	}
}

// A bound one past the 64-bit range is refused, in either direction, rather
// than read as another value.
func TestRead_SequenceBounds_FailurePath(t *testing.T) {
	rows := []struct {
		name, source, wantErr string
	}{
		{
			name:    "below the range",
			source:  "CREATE SEQUENCE dbo.s AS bigint MINVALUE -9223372036854775809;",
			wantErr: `(?s).*invalid integer "-9223372036854775809".*`,
		},
		{
			name:    "above the range",
			source:  "CREATE SEQUENCE dbo.s AS bigint MAXVALUE 9223372036854775808;",
			wantErr: `(?s).*invalid integer "9223372036854775808".*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.source), platform.SQLServer)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}
