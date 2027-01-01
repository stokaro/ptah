package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/readscope"
)

// noteTableStorage reads a table's CREATE_OPTIONS: whether its row format was
// stated, and the secondary engine it names, as the MySQL owner's observation.
// It returns a note for every option the model does not hold. SECONDARY_LOAD
// says whether the table is loaded into its secondary engine, which is a state
// of the server and no part of the schema.
func noteTableStorage(table *catalog.Table, createOptions string) ([]catalog.UnmodeledObject, error) {
	var notes []catalog.UnmodeledObject
	scanner := lexer.NewLexerWithOptions(createOptions, dialectlexer.Options("mysql"))
	for option := scanner.NextToken(); option.Type != lexer.TokenEOF; option = scanner.NextToken() {
		if option.Type != lexer.TokenIdentifier {
			continue
		}
		name := strings.ToUpper(option.Value)
		if equals := scanner.NextToken(); !equals.MatchOperatorValue("=") {
			continue
		}
		value := scanner.NextToken() // The value belongs to the option and may carry private data.
		switch name {
		case "ROW_FORMAT":
			table.RowFormatExplicit = true
			continue
		case "SECONDARY_ENGINE":
			facets, err := mysqlsecondary.WithObservedEngine(table.Facets, strings.Trim(value.Value, `"`))
			if err != nil {
				return nil, fmt.Errorf("table %s: %w", table.Name, err)
			}
			table.Facets = facets
			continue
		case "SECONDARY_LOAD":
			continue
		}
		notes = append(notes, catalog.UnmodeledObject{
			Kind: "table storage option", Name: table.Name + " " + name, Table: table.Name,
			Reason: "Ptah does not model this MySQL table option",
		})
	}
	return notes, nil
}

// claimSecondaryEngine records that the read describes the secondary engine of
// every table and the columns kept out of it, so a table read without one has
// none. MariaDB has neither clause, so a read of it claims nothing.
func claimSecondaryEngine(account sessionAccount, schema *catalog.Database) error {
	if account.mariaDB {
		return nil
	}
	claim, err := mysqlsecondary.Coverage(schemaext.Observed)
	if err != nil {
		return err
	}
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(claim)
	return err
}

type columnAttribute struct {
	table, column, option string
}

func protectedColumnAttributes(table, column, extra string, srid sql.NullInt64) []columnAttribute {
	var attributes []columnAttribute
	for word := range strings.FieldsSeq(extra) {
		if strings.EqualFold(word, "INVISIBLE") {
			attributes = append(attributes, columnAttribute{table: table, column: column, option: "INVISIBLE"})
			break
		}
	}
	if srid.Valid {
		attributes = append(attributes, columnAttribute{table: table, column: column, option: "SRID"})
	}
	return attributes
}

func refuseProtectedColumnAttributes(ctx context.Context, dialect, database, current string, attributes []columnAttribute) error {
	if len(attributes) == 0 || !readscope.Needs(ctx, readscope.Tables) {
		return nil
	}
	scope := readscope.Read{Dialect: dialect, Current: current}
	for _, attribute := range attributes {
		scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: database, Name: attribute.table})
	}
	for i, kept := range readscope.Keeps(ctx, scope) {
		if kept {
			attribute := attributes[i]
			return fmt.Errorf("%w: column %q of table %q has the %s attribute, which Ptah cannot preserve on MODIFY COLUMN; leave the table out with --exclude",
				ptaherr.ErrUnsupportedFeature, attribute.column, catalog.QualifyTableName(database, attribute.table), attribute.option)
		}
	}
	return nil
}
