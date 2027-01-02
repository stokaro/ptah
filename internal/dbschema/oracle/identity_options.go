package oracle

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/oracleidentity"
)

// identityOptionsQuery reads the option list of the sequence behind each
// identity column of an account.
const identityOptionsQuery = `
SELECT table_name, column_name, identity_options
FROM all_tab_identity_cols
WHERE owner = :1`

// readIdentityOptions fills in the options of each identity column of
// columns, keyed by table. Without them a description of the table declares a
// bare GENERATED ... AS IDENTITY, and a table built from it numbers its rows
// from 1 by 1 whatever the column it describes does.
func (r *Reader) readIdentityOptions(ctx context.Context, columns map[string][]catalog.Column) error {
	identities := make(map[[2]string]*catalog.Column)
	for table := range columns {
		for i := range columns[table] {
			if column := &columns[table][i]; column.IdentityGeneration != "" {
				identities[[2]string{table, column.Name}] = column
			}
		}
	}
	if len(identities) == 0 {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, identityOptionsQuery, r.schema)
	if err != nil {
		return fmt.Errorf("failed to query identity options: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var table, name, text string
		if err := rows.Scan(&table, &name, &text); err != nil {
			return fmt.Errorf("failed to scan identity options: %w", err)
		}
		column, read := identities[[2]string{table, name}]
		if !read {
			continue
		}
		options, err := oracleidentity.FromCatalog(text)
		if err != nil {
			return fmt.Errorf("identity column %s.%s: %w", table, name, err)
		}
		column.IdentityStart, column.IdentityIncrement, column.IdentityOptions = options.Start(), options.Increment(), options.List()
	}
	return rows.Err()
}
