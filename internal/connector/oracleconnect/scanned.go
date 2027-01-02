package oracleconnect

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sijms/go-ora/v3/types"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/connector"
)

// The type names the second read gives a column whose values scan as time.Time.
const (
	typeDate                   = "DATE"
	typeTimestamp              = "TIMESTAMP"
	typeTimestampTimeZone      = "TIMESTAMP WITH TIME ZONE"
	typeTimestampLocalTimeZone = "TIMESTAMP WITH LOCAL TIME ZONE"
)

// dumpTypes maps the type number DUMP prints to the type it names. A column
// and an expression of one type have different numbers.
var dumpTypes = map[int]string{
	12: typeDate, 13: typeDate,
	180: typeTimestamp, 187: typeTimestamp,
	181: typeTimestampTimeZone, 188: typeTimestampTimeZone,
	231: typeTimestampLocalTimeZone, 232: typeTimestampLocalTimeZone,
}

// RereadScanned asks the server for the type of each column that scanned as a
// time. go-ora names no column type, and it binds a time.Time as a DATE, which
// drops the fraction of a TIMESTAMP. A query that cannot be read as a subquery
// leaves its times without a type, and [Service.BindScanned] refuses them.
func (Service) RereadScanned(query string, page connector.ScannedPage) *connector.Reread {
	positions := timePositions(page)
	if len(positions) == 0 {
		return nil
	}
	statements := sqlutil.SplitStatementsWithoutCommentsForDialect(query, platform.Oracle)
	if len(statements) != 1 {
		return nil
	}
	selected := make([]string, len(positions))
	for index, position := range positions {
		selected[index] = fmt.Sprintf(`DUMP("%s")`, strings.ReplaceAll(page.Names[position], `"`, `""`))
	}
	return &connector.Reread{
		Query: fmt.Sprintf("SELECT %s FROM (\n%s\n)", strings.Join(selected, ", "), statements[0]),
		Apply: func(first, second connector.ScannedPage) connector.ScannedPage {
			first.Types = slices.Clone(first.Types)
			for index, position := range positions {
				first.Types[position] = dumpType(second.Rows, index)
			}
			return first
		},
	}
}

// BindText gives a number as its text, since a string column compared with a
// numeric argument is converted to a number.
func (Service) BindText(_ string, value any) any { return connector.ScalarText(value) }

// timePositions lists the columns that hold a time in any row of the page.
func timePositions(page connector.ScannedPage) []int {
	positions := make([]int, 0)
	for position := range page.Types {
		if slices.ContainsFunc(page.Rows, func(row []any) bool {
			_, ok := row[position].(time.Time)
			return ok
		}) {
			positions = append(positions, position)
		}
	}
	return positions
}

// dumpType reads the type of column from the first DUMP that names one: a
// NULL dumps as the word NULL. A column no row names a known type for has none.
func dumpType(rows [][]any, column int) string {
	for _, row := range rows {
		text, _ := row[column].(string)
		number, ok := strings.CutPrefix(text, "Typ=")
		if !ok {
			continue
		}
		number, _, _ = strings.Cut(number, " ")
		code, err := strconv.Atoi(number)
		if err != nil {
			continue
		}
		return dumpTypes[code]
	}
	return ""
}

// BindScanned binds a time at the type of its column.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	moment, ok := value.(time.Time)
	if !ok {
		return s.Base.BindScanned(databaseType, value)
	}
	switch databaseType {
	case typeDate:
		return moment, nil
	case typeTimestamp:
		return types.NewTimeStamp(moment), nil
	case typeTimestampTimeZone, typeTimestampLocalTimeZone:
		return types.NewTimeStampTZ(moment), nil
	default:
		return nil, errors.New("go-ora reads it as a time, and it is neither a DATE nor a TIMESTAMP, " +
			"so it cannot be bound back: select it with TO_CHAR and convert the argument in the statement")
	}
}
