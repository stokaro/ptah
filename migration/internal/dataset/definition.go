package dataset

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strings"
)

// Definition is a dataset another file format declares, where a manifest would
// name the same tables. Exactly one of OpenDirectory and Tables is set.
//
// A definition asks for less than a manifest writes out. Its directory can hold
// files and columns the database does not have, and its generated tables name
// only the columns whose values matter. What is left out is decided against the
// shape of the tables, in [Dataset.Plan].
type Definition struct {
	// Name names the dataset in messages and in the record of a load.
	Name string
	// Source is the text of the declaration. Its digest identifies the dataset,
	// as the digest of a manifest's bytes does.
	Source []byte
	// Seed drives every generated value.
	Seed int64

	// OpenDirectory opens a directory that holds CSV files at any depth, each
	// named <table>.csv, <schema>.<table>.csv or <database>.<schema>.<table>.csv.
	// `\N` is NULL, and so is an empty field of a column that cannot hold an
	// empty string. The format that declares the dataset decides which directories
	// it opens. Every load opens it again.
	OpenDirectory func() (*os.Root, error)
	// Directory names it in messages.
	Directory string
	// Include and Exclude are patterns a table is selected by, matched against
	// <table> and <schema>.<table>. No Include selects every table.
	Include, Exclude []string

	// Tables are generated, a row at a time.
	Tables []DefinedTable
}

// DefinedTable is a generated table of a [Definition]. A column it does not list
// gets a value of its type, unless the server fills it.
type DefinedTable struct {
	// Name is the table, as <table> or <schema>.<table>, without quotes.
	Name    string
	Rows    int
	Columns []DefinedColumn
}

// DefinedColumn is a column whose values an expression writes.
type DefinedColumn struct {
	Name string
	// Reads are the columns of the same row whose values the expression needs.
	Reads []string
	// Writer returns the function that writes the column of one row after
	// another. Each load asks for its own, so two loads of one definition can
	// run at the same time.
	Writer func() func(GeneratedRow) (sql.NullString, error)
}

// GeneratedRow is the row an expression writes a column of.
type GeneratedRow struct {
	// Index counts the rows of the table from 0.
	Index int
	// Column is the column the value is for.
	Column Column
	// Values holds the columns the expression reads, by name.
	Values map[string]RowValue
	// Random draws the column's random values. The same seed gives the same
	// ones on every run.
	Random *rand.Rand
}

// RowValue is the value another column of the row has.
type RowValue struct {
	Column Column
	Value  sql.NullString
}

// Pin reads the dataset and names it by its bytes, as [Dataset.Pin] does.
func (d *Definition) Pin() (Pin, error) {
	opened, err := d.open()
	if err != nil {
		return Pin{}, err
	}
	pin := opened.Pin()
	pin.definition = d
	return pin, nil
}

// open reads every file the definition selects and validates what does not need
// the database.
func (d *Definition) open() (*Dataset, error) {
	declared := manifest{Seed: d.Seed}
	sum := sha256.Sum256(d.Source)
	digest := hex.EncodeToString(sum[:])
	if d.OpenDirectory == nil {
		for _, table := range d.Tables {
			columns := make([]columnSpec, 0, len(table.Columns))
			for i := range table.Columns {
				columns = append(columns, columnSpec{Column: table.Columns[i].Name, expression: &table.Columns[i]})
			}
			declared.Tables = append(declared.Tables, tableSpec{
				Table: identifier(table.Name), Generate: &generateSpec{Rows: table.Rows, Columns: columns, derive: true},
			})
		}
		return declared.open(d.Name, digest, nil)
	}
	root, err := d.OpenDirectory()
	if err != nil {
		return nil, fmt.Errorf("%s: open the directory: %w", d.Name, err)
	}
	defer root.Close()
	files, err := d.files(root.FS())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", d.Name, err)
	}
	declared.Tables = files
	opened, err := declared.open(d.Name, digest, root.FS())
	if err != nil {
		return nil, err
	}
	opened.partial = true
	return opened, nil
}

// nullMarker is how a field of a directory's CSV file writes NULL.
const nullMarker = `\N`

// files lists the CSV files the definition selects, in path order.
func (d *Definition) files(root fs.FS) ([]tableSpec, error) {
	for _, pattern := range slices.Concat(d.Include, d.Exclude) {
		if _, err := path.Match(pattern, ""); err != nil {
			return nil, refusef("pattern %q is not valid", pattern)
		}
	}
	var tables []tableSpec
	err := fs.WalkDir(root, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		base, isCSV := strings.CutSuffix(entry.Name(), ".csv")
		if entry.IsDir() || !isCSV {
			return nil
		}
		parts := strings.Split(base, ".")
		if len(parts) > 3 || slices.Contains(parts, "") {
			return refusef("%s names no table: want <table>.csv, <schema>.<table>.csv or <database>.<schema>.<table>.csv", name)
		}
		// The database part says where an export came from. The test loads
		// into the one database it has.
		table := strings.Join(parts[max(0, len(parts)-2):], ".")
		if d.selects(table) {
			tables = append(tables, tableSpec{Table: identifier(table), CSV: name, Null: new(nullMarker)})
		}
		return nil
	})
	switch {
	case err != nil:
		return nil, err
	case len(tables) == 0:
		return nil, refusef("the directory %s holds no CSV file that include and exclude select", d.Directory)
	}
	return tables, nil
}

// selects reports whether include and exclude keep a table, written as <table>
// or <schema>.<table>.
func (d *Definition) selects(table string) bool {
	matches := func(pattern string) bool {
		whole, _ := path.Match(pattern, table)
		name, _ := path.Match(pattern, table[strings.LastIndexByte(table, '.')+1:])
		return whole || name
	}
	return (len(d.Include) == 0 || slices.ContainsFunc(d.Include, matches)) && !slices.ContainsFunc(d.Exclude, matches)
}

// identifier quotes the parts of a dotted name that a statement would fold or
// misread, so a name taken from a file name or a declaration names the relation
// it spells.
func identifier(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		plain := part != "" && strings.Trim(part, "abcdefghijklmnopqrstuvwxyz0123456789_") == "" && (part[0] < '0' || part[0] > '9')
		if !plain {
			parts[i] = `"` + strings.ReplaceAll(part, `"`, `""`) + `"`
		}
	}
	return strings.Join(parts, ".")
}

// fitted returns the source as a partial dataset loads it into shape: without the
// columns the table does not have or computes itself, and with NULL for an empty
// field the column's type does not hold. A column the table does not have is also
// how a misspelled one looks, so the source names it in skipped.
func (t *sourceTable) fitted(shape Table) (*sourceTable, error) {
	var keep []int
	var columns []Column
	var skipped []string
	for index, name := range t.header {
		at := slices.IndexFunc(shape.Columns, func(column Column) bool { return column.Name == name })
		switch {
		case at < 0:
			skipped = append(skipped, name)
		case !shape.Columns[at].Computed:
			keep = append(keep, index)
			columns = append(columns, shape.Columns[at])
		}
	}
	if len(keep) == 0 {
		return nil, refusef("%s holds no column of the table", t.spec.CSV)
	}
	fitted := *t
	fitted.skipped = skipped
	fitted.header = make([]string, 0, len(keep))
	for _, column := range columns {
		fitted.header = append(fitted.header, column.Name)
	}
	fitted.rows = make([]row, 0, len(t.rows))
	values := make([]sql.NullString, len(keep))
	for _, packed := range t.rows {
		all := packed.values()
		for i, index := range keep {
			values[i] = all[index]
			if values[i].String == "" && !columns[i].holdsEmptyText() {
				values[i] = sql.NullString{}
			}
		}
		fitted.rows = append(fitted.rows, packRow(values))
	}
	return &fitted, nil
}

// holdsEmptyText reports whether an empty field stays an empty string. The server
// then refuses one that is not a value of the type, such as an enum label or a
// JSON document, which is what tells an author to write NULL.
func (c Column) holdsEmptyText() bool {
	return c.Kind == KindText || c.Kind == KindEnum || c.Kind == KindJSON
}

// derived returns the source of a generated table with a generator for every
// column its definition does not list and the server does not fill.
func (t *sourceTable) derived(shape Table, inDataset func(string) bool) (*sourceTable, error) {
	generate := *t.spec.Generate
	generate.Columns = slices.Clone(generate.Columns)
	listed := make(map[string]bool, len(generate.Columns))
	for _, column := range generate.Columns {
		listed[column.Column] = true
	}
	for _, column := range shape.Columns {
		if listed[column.Name] || column.Computed || column.HasDefault {
			continue
		}
		spec, err := deriveColumn(shape, column, inDataset)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", column.Name, err)
		}
		if spec != nil {
			generate.Columns = append(generate.Columns, *spec)
		}
	}
	derived := *t
	derived.spec.Generate = &generate
	return &derived, nil
}

// deriveColumn picks the generator of a column nobody wrote a value for. It
// returns nil for a nullable column it leaves NULL.
func deriveColumn(shape Table, column Column, inDataset func(string) bool) (*columnSpec, error) {
	for _, key := range shape.ForeignKeys {
		if slices.Contains(key.Columns, column.Name) {
			return deriveReference(shape, column, key, inDataset)
		}
	}
	for _, key := range shape.Keys {
		if slices.Contains(key.Columns, column.Name) {
			return deriveDistinct(column)
		}
	}
	return deriveValue(column)
}

// deriveReference draws a foreign key column from the rows of its parent.
func deriveReference(shape Table, column Column, key ForeignKey, inDataset func(string) bool) (*columnSpec, error) {
	switch {
	case len(key.Columns) == 1 && key.Parent != shape.Name && inDataset(key.Parent):
		return &columnSpec{Column: column.Name, Reference: &referenceSpec{}}, nil
	case !column.NotNull:
		return nil, nil
	case len(key.Columns) > 1:
		return nil, refusef("foreign key %s has several columns, and a generated row cannot draw them together", key.Name)
	case key.Parent == shape.Name:
		return nil, refusef("the table references itself through %s, and the column is NOT NULL", key.Name)
	}
	return nil, refusef("it references %s, which the dataset does not generate; add a table block for it, or set the column's value", key.Parent)
}

// deriveDistinct gives every row of a key column a value of its own. A text key
// gets the number alone, which fits a narrow column.
func deriveDistinct(column Column) (*columnSpec, error) {
	switch column.Kind {
	case KindInteger, KindText:
		return &columnSpec{Column: column.Name, Sequence: &sequenceSpec{}}, nil
	case KindUUID:
		return &columnSpec{Column: column.Name, UUID: &struct{}{}}, nil
	}
	return nil, refusef("it is part of a key, and Ptah generates no distinct values of type %s; set its value", column.Type)
}

// deriveValue draws an ordinary column from a small range of its type.
func deriveValue(column Column) (*columnSpec, error) {
	spec := &columnSpec{Column: column.Name}
	switch {
	case column.Kind == KindUUID:
		spec.UUID = &struct{}{}
	case column.Kind == KindInteger:
		spec.Uniform = &uniformSpec{Min: "1", Max: "1000"}
	case column.Kind == KindNumeric:
		spec.Uniform = &uniformSpec{Min: "0", Max: numericCeiling(column)}
	case column.Kind == KindText:
		spec.Text = &textSpec{Length: generatedTextLength}
		if column.MaxLength > 0 {
			spec.Text.Length = min(spec.Text.Length, column.MaxLength)
		}
	case column.Kind == KindBoolean:
		spec.Choice = &choiceSpec{Values: []string{"true", "false"}}
	case column.Kind == KindDate, column.Kind == KindTimestamp:
		spec.Uniform = &uniformSpec{Min: "2020-01-01", Max: "2029-12-31"}
	case column.Kind == KindEnum && len(column.Labels) > 0:
		spec.Choice = &choiceSpec{Values: column.Labels}
	case !column.NotNull:
		return nil, nil
	default:
		return nil, refusef("Ptah generates no values of type %s; set its value", column.Type)
	}
	return spec, nil
}

// generatedTextLength is the length of a text nobody asked a length for.
const generatedTextLength = 12

// numericCeiling is the largest value a derived numeric column draws: below 1000,
// and below the digits the column keeps before its decimal point.
func numericCeiling(column Column) string {
	digits := 3
	if column.Bounded {
		digits = min(digits, column.Precision-column.Scale)
	}
	if digits <= 0 {
		return "0"
	}
	return strings.Repeat("9", digits)
}

// evaluationOrder sorts the columns of a generated table so that a column an
// expression reads comes before it, and refuses a read no value answers.
func evaluationOrder(columns []columnSpec) ([]int, error) {
	position := make(map[string]int, len(columns))
	for index, column := range columns {
		position[column.Column] = index
	}
	order := make([]int, 0, len(columns))
	state := make([]int, len(columns))
	const visiting, done = 1, 2
	var visit func(index int) error
	visit = func(index int) error {
		switch state[index] {
		case done:
			return nil
		case visiting:
			return refusef("column %s reads itself through the columns it reads", columns[index].Column)
		}
		state[index] = visiting
		if expression := columns[index].expression; expression != nil {
			for _, name := range expression.Reads {
				read, found := position[name]
				switch {
				case !found:
					return refusef("column %s reads row.%s, and the dataset writes no such column; "+
						"the server fills it, or the table does not have it", columns[index].Column, name)
				case columns[read].Reference != nil:
					return refusef("column %s reads row.%s, which is drawn from its parent table as the rows are written; "+
						"set its value to read it", columns[index].Column, name)
				}
				if err := visit(read); err != nil {
					return err
				}
			}
		}
		state[index] = done
		order = append(order, index)
		return nil
	}
	for index := range columns {
		if err := visit(index); err != nil {
			return nil, err
		}
	}
	return order, nil
}
