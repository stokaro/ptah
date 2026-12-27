package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/readscope"
)

func noteTableStorage(table *catalog.Table, createOptions string) []catalog.UnmodeledObject {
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
		scanner.NextToken() // The value belongs to the option and may carry private data.
		if name == "ROW_FORMAT" {
			table.RowFormatExplicit = true
			continue
		}
		notes = append(notes, catalog.UnmodeledObject{
			Kind: "table storage option", Name: table.Name + " " + name, Table: table.Name,
			Reason: "Ptah does not model this MySQL table option",
		})
	}
	return notes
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
