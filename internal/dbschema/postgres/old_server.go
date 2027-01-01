package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/ptaherr"
)

// oldestReadVersion is the server_version_num of PostgreSQL 11.0, the oldest
// release whose catalog a schema read asks nothing it does not have. Measured:
// a read of 11.16 is complete, 10.21 has no pg_index.indnkeyatts, and 9.6.24 no
// pg_attribute.attidentity.
const oldestReadVersion = 110000

// missingCatalogObject are the SQLSTATE codes of a query that names a column, a
// relation or a function the server does not have.
var missingCatalogObject = []string{"42703", "42P01", "42883"}

// explainOldServer names the oldest server Ptah reads when a schema read failed
// for a catalog object a server below it does not have. The server's own
// message names only the object, which says nothing about the cause. Any other
// failure is returned as it is.
func (r *Reader) explainOldServer(ctx context.Context, failure error) error {
	refused, ok := errors.AsType[*pgconn.PgError](failure)
	if !ok || !slices.Contains(missingCatalogObject, refused.Code) {
		return failure
	}
	var number int
	var version string
	err := r.db.QueryRowContext(ctx,
		"SELECT current_setting('server_version_num')::integer, current_setting('server_version')").Scan(&number, &version)
	if err != nil || number >= oldestReadVersion {
		return failure
	}
	return fmt.Errorf("%w: the server is PostgreSQL %s, and the oldest version whose schema Ptah reads is PostgreSQL 11: %w",
		ptaherr.ErrUnsupportedFeature, version, failure)
}
