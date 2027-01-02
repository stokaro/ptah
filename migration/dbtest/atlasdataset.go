package dbtest

import (
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"

	"ptah.run/internal/fileurl"
	"ptah.run/migration/internal/dataset"
)

// The dataset kinds an Atlas test file can declare here.
const (
	atlasDatasetCSV       = "csv"
	atlasDatasetSynthetic = "synthetic"
)

// DatasetDefinition is a dataset an Atlas test file declares in a top-level
// `dataset` block. The reader of `.test.hcl` files supplies it, and no other
// caller can make one: a dataset outside an Atlas file is a manifest.
type DatasetDefinition struct{ definition *dataset.Definition }

// atlasDatasets reads the top-level `dataset` blocks, by kind and name.
func atlasDatasets(body *hclsyntax.Body, scope atlasScope, source []byte, dir string) (map[string]*DatasetDefinition, error) {
	datasets := make(map[string]*DatasetDefinition)
	for _, block := range body.Blocks {
		if block.Type != "dataset" {
			continue
		}
		line := block.TypeRange.Start.Line
		if len(block.Labels) != 2 {
			return nil, fmt.Errorf("%s:%d: a top-level `dataset` needs two labels, its kind and its name, got %q",
				scope.filename, line, block.Labels)
		}
		key := strings.Join(block.Labels, ".")
		if datasets[key] != nil {
			return nil, fmt.Errorf("%s:%d: dataset %s is declared twice", scope.filename, line, key)
		}
		definition := &dataset.Definition{
			Name:   fmt.Sprintf("dataset.%s (%s)", key, scope.filename),
			Source: block.Range().SliceBytes(source),
		}
		var err error
		switch block.Labels[0] {
		case atlasDatasetCSV:
			err = atlasCSVDataset(block, scope, dir, definition)
		case atlasDatasetSynthetic:
			err = atlasSyntheticDataset(block, scope, definition)
		default:
			err = fmt.Errorf("%s:%d: unsupported dataset kind %q: want %q or %q", scope.filename, line,
				block.Labels[0], atlasDatasetCSV, atlasDatasetSynthetic)
		}
		if err != nil {
			return nil, err
		}
		datasets[key] = &DatasetDefinition{definition: definition}
	}
	return datasets, nil
}

// atlasCSVDataset translates `dataset "csv"`: a directory with a file per table,
// inside the directory of the test file. It is opened once here, so a path that
// leads out of that directory is refused with the file. A directory that is not
// there is refused before the run, and only when a case that runs loads it.
func atlasCSVDataset(block *hclsyntax.Block, scope atlasScope, dir string, definition *dataset.Definition) error {
	for _, name := range []string{"sampler", "masks"} {
		if attr := block.Body.Attributes[name]; attr != nil {
			return fmt.Errorf("%s:%d: Ptah does not apply `%s` of an Atlas dataset; name a manifest with its rules in a YAML test file",
				scope.filename, attr.NameRange.Start.Line, name)
		}
	}
	if err := atlasRejectUnknownAttrs(block, scope.filename, "src", "include", "exclude", "batch"); err != nil {
		return err
	}
	if err := atlasRejectNested(block, scope.filename); err != nil {
		return err
	}
	source, err := atlasRequiredString(block, "src", scope)
	if err != nil {
		return err
	}
	if strings.Contains(source, "://") && !fileurl.Is(source) {
		return fmt.Errorf("%s:%d: src must be a local directory", scope.filename, block.Body.Attributes["src"].NameRange.Start.Line)
	}
	path := fileurl.Trim(source)
	place := fmt.Sprintf("%s:%d: src", scope.filename, block.Body.Attributes["src"].NameRange.Start.Line)
	definition.Directory = path
	definition.OpenDirectory = func() (*os.Root, error) {
		root, err := atlasTestRoot(dir)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", place, err)
		}
		defer root.Close()
		name := filepath.FromSlash(path)
		directory, err := root.OpenRoot(name)
		if err != nil {
			// Windows answers for a file as for a name that is not there.
			if info, statErr := root.Stat(name); statErr == nil && !info.IsDir() {
				return nil, fmt.Errorf("%s: %s is not a directory", place, path)
			}
			return nil, fmt.Errorf("%s: %w; %s", place, err, atlasOutsideTestDir)
		}
		return directory, nil
	}
	directory, err := definition.OpenDirectory()
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return err
	default:
		if err := directory.Close(); err != nil {
			return fmt.Errorf("%s: %w", place, err)
		}
	}
	for name, patterns := range map[string]*[]string{"include": &definition.Include, "exclude": &definition.Exclude} {
		if block.Body.Attributes[name] == nil {
			continue
		}
		if *patterns, err = atlasStringList(block, name, scope); err != nil {
			return err
		}
	}
	return atlasBatch(block, scope)
}

// atlasSyntheticDataset translates `dataset "synthetic"`: rows generated from
// the shape of the tables it names.
func atlasSyntheticDataset(block *hclsyntax.Block, scope atlasScope, definition *dataset.Definition) error {
	if err := atlasRejectUnknownAttrs(block, scope.filename, "seed", "batch"); err != nil {
		return err
	}
	if block.Body.Attributes["seed"] != nil {
		seed, err := atlasWholeNumber(block, "seed", scope)
		if err != nil {
			return err
		}
		definition.Seed = seed
	}
	if err := atlasBatch(block, scope); err != nil {
		return err
	}
	for _, table := range block.Body.Blocks {
		if table.Type != "table" || len(table.Labels) != 1 {
			return fmt.Errorf("%s:%d: a synthetic dataset takes `table` blocks with one label, the table's name",
				scope.filename, table.TypeRange.Start.Line)
		}
		defined, err := atlasSyntheticTable(table, scope)
		if err != nil {
			return err
		}
		definition.Tables = append(definition.Tables, defined)
	}
	if len(definition.Tables) == 0 {
		return fmt.Errorf("%s:%d: a synthetic dataset needs at least one `table` block", scope.filename, block.TypeRange.Start.Line)
	}
	return nil
}

func atlasSyntheticTable(block *hclsyntax.Block, scope atlasScope) (dataset.DefinedTable, error) {
	table := dataset.DefinedTable{Name: block.Labels[0]}
	if attr := block.Body.Attributes["total"]; attr != nil {
		return table, fmt.Errorf("%s:%d: Ptah reports what a step did to the rows the test loads, and does not scale it to `total` rows; "+
			"remove the attribute, and set the limits for the rows you load", scope.filename, attr.NameRange.Start.Line)
	}
	if err := atlasRejectUnknownAttrs(block, scope.filename, "rows"); err != nil {
		return table, err
	}
	rows, err := atlasWholeNumber(block, "rows", scope)
	if err != nil {
		return table, err
	}
	if rows < 1 || rows > dataset.MaxTableRows {
		return table, fmt.Errorf("%s:%d: rows must be between 1 and %d", scope.filename,
			block.Body.Attributes["rows"].NameRange.Start.Line, dataset.MaxTableRows)
	}
	table.Rows = int(rows)
	for _, column := range block.Body.Blocks {
		if column.Type != "column" || len(column.Labels) != 1 {
			return table, fmt.Errorf("%s:%d: a `table` takes `column` blocks with one label, the column's name",
				scope.filename, column.TypeRange.Start.Line)
		}
		defined, err := atlasColumnValue(column, scope)
		if err != nil {
			return table, err
		}
		table.Columns = append(table.Columns, defined)
	}
	return table, nil
}

// atlasColumnValue translates a `column` block, whose `value` is evaluated for
// every row.
//
// The expression is evaluated once here, with unknown values for the row, so an
// unknown function, a wrong argument type and a reference to something other than
// `row` and `var` are refused with their position before a database is created.
func atlasColumnValue(block *hclsyntax.Block, scope atlasScope) (dataset.DefinedColumn, error) {
	column := dataset.DefinedColumn{Name: block.Labels[0]}
	if err := atlasRejectUnknownAttrs(block, scope.filename, "value"); err != nil {
		return column, err
	}
	if err := atlasRejectNested(block, scope.filename); err != nil {
		return column, err
	}
	attr := block.Body.Attributes["value"]
	if attr == nil {
		return column, fmt.Errorf("%s:%d: `column` requires value", scope.filename, block.TypeRange.Start.Line)
	}
	for _, reference := range attr.Expr.Variables() {
		if reference.RootName() != "row" {
			continue
		}
		name := ""
		if len(reference) > 1 {
			if field, isName := reference[1].(hcl.TraverseAttr); isName {
				name = field.Name
			}
		}
		if name == "" {
			return column, fmt.Errorf("%s:%d: value reads `row` as row.index or row.<column>", scope.filename, attr.NameRange.Start.Line)
		}
		if name != "index" && !slices.Contains(column.Reads, name) {
			column.Reads = append(column.Reads, name)
		}
	}
	trial := map[string]cty.Value{"index": cty.UnknownVal(cty.Number)}
	for _, name := range column.Reads {
		trial[name] = cty.DynamicVal
	}
	// #nosec G404 -- a throwaway stream for functions that draw without an
	// argument; no value of the trial is used.
	if _, err := newRowEvaluator(attr.Expr, scope.ctx, rand.New(rand.NewPCG(0, 0))).evaluate(trial); err != nil {
		return column, fmt.Errorf("%s:%d: value: %w", scope.filename, attr.NameRange.Start.Line, err)
	}
	column.Writer = func() func(dataset.GeneratedRow) (sql.NullString, error) {
		return newRowEvaluator(attr.Expr, scope.ctx, nil).write
	}
	return column, nil
}

// rowEvaluator evaluates one column's expression for row after row. It is not
// safe for concurrent use.
type rowEvaluator struct {
	expression hclsyntax.Expression
	ctx        *hcl.EvalContext
	random     *randomSource
}

func newRowEvaluator(expression hclsyntax.Expression, file *hcl.EvalContext, stream *rand.Rand) *rowEvaluator {
	random := &randomSource{stream: stream}
	ctx := file.NewChild()
	ctx.Variables = make(map[string]cty.Value)
	ctx.Functions = random.functions()
	return &rowEvaluator{expression: expression, ctx: ctx, random: random}
}

func (e *rowEvaluator) evaluate(row map[string]cty.Value) (cty.Value, error) {
	e.ctx.Variables["row"] = cty.ObjectVal(row)
	value, diags := e.expression.Value(e.ctx)
	if diags.HasErrors() {
		return cty.NilVal, diags
	}
	return value, nil
}

// write writes the column of one row, as a [dataset.DefinedColumn] asks.
func (e *rowEvaluator) write(row dataset.GeneratedRow) (sql.NullString, error) {
	e.random.stream = row.Random
	values := map[string]cty.Value{"index": cty.NumberIntVal(int64(row.Index))}
	for name, read := range row.Values {
		value, err := rowValue(read)
		if err != nil {
			return sql.NullString{}, err
		}
		values[name] = value
	}
	value, err := e.evaluate(values)
	if err != nil {
		return sql.NullString{}, err
	}
	return columnText(value, row.Column)
}

// rowValue is the value of another column as an expression reads it: a number or
// a boolean for a column of that kind, and its text otherwise.
func rowValue(read dataset.RowValue) (cty.Value, error) {
	want := cty.String
	switch read.Column.Kind {
	case dataset.KindInteger, dataset.KindNumeric:
		want = cty.Number
	case dataset.KindBoolean:
		want = cty.Bool
	}
	if !read.Value.Valid {
		return cty.NullVal(want), nil
	}
	value, err := convert.Convert(cty.StringVal(read.Value.String), want)
	if err != nil {
		return cty.NilVal, fmt.Errorf("read row.%s: %w", read.Column.Name, err)
	}
	return value, nil
}

// columnText writes an evaluated value the way the column stores it, so the
// server has nothing to round: a number with the scale of its column, and a time
// without its clock part for a date.
func columnText(value cty.Value, column dataset.Column) (sql.NullString, error) {
	if value.IsNull() {
		return sql.NullString{}, nil
	}
	if value.Type() == cty.Number && (column.Kind == dataset.KindNumeric || column.Kind == dataset.KindInteger) {
		return sql.NullString{String: dataset.FormatNumber(value.AsBigFloat(), column), Valid: true}, nil
	}
	text, err := convert.Convert(value, cty.String)
	if err != nil {
		return sql.NullString{}, fmt.Errorf("the value is %s, and a column takes text, a number, true, false or null",
			value.Type().FriendlyName())
	}
	written := text.AsString()
	if column.Kind == dataset.KindDate {
		if at, err := time.Parse(time.DateTime, written); err == nil {
			written = at.Format(time.DateOnly)
		}
	}
	return sql.NullString{String: written, Valid: true}, nil
}

// atlasBatch checks `batch`, the number of rows an INSERT carries. It changes no
// row, and Ptah picks its own size, so a valid value has nothing left to decide.
func atlasBatch(block *hclsyntax.Block, scope atlasScope) error {
	if block.Body.Attributes["batch"] == nil {
		return nil
	}
	size, err := atlasWholeNumber(block, "batch", scope)
	if err != nil {
		return err
	}
	if size < 1 {
		return fmt.Errorf("%s:%d: batch must be at least 1", scope.filename, block.Body.Attributes["batch"].NameRange.Start.Line)
	}
	return nil
}

// atlasWholeNumber reads a required attribute that is a whole number of 64 bits.
func atlasWholeNumber(block *hclsyntax.Block, name string, scope atlasScope) (int64, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return 0, fmt.Errorf("%s:%d: `%s` requires %s", scope.filename, block.TypeRange.Start.Line, block.Type, name)
	}
	value, diags := attr.Expr.Value(scope.ctx)
	if diags.HasErrors() {
		return 0, fmt.Errorf("%s:%d: %s: %s", scope.filename, attr.NameRange.Start.Line, name, diags.Error())
	}
	if !value.IsNull() && value.Type() == cty.Number && value.AsBigFloat().IsInt() {
		if whole, accuracy := value.AsBigFloat().Int64(); accuracy == 0 {
			return whole, nil
		}
	}
	return 0, fmt.Errorf("%s:%d: %s must be a whole number", scope.filename, attr.NameRange.Start.Line, name)
}

// atlasDatasetStep translates `dataset { use = dataset.<kind>.<name> }`.
func atlasDatasetStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	if err := atlasRejectUnknownAttrs(step, scope.filename, "use"); err != nil {
		return Step{}, err
	}
	attr := step.Body.Attributes["use"]
	if attr == nil {
		return Step{}, fmt.Errorf("%s:%d: `dataset` requires use", scope.filename, step.TypeRange.Start.Line)
	}
	path := atlasReferencePath(attr.Expr)
	if len(path) != 3 || path[0] != "dataset" {
		return Step{}, fmt.Errorf("%s:%d: use must name a block of this file as dataset.<kind>.<name>",
			scope.filename, attr.NameRange.Start.Line)
	}
	key := strings.Join(path[1:], ".")
	definition := scope.datasets[key]
	if definition == nil {
		return Step{}, fmt.Errorf("%s:%d: no `dataset %q %q` block is declared in this file",
			scope.filename, attr.NameRange.Start.Line, path[1], path[2])
	}
	return Step{Name: "dataset " + key, Dataset: &DatasetStep{Definition: definition}}, nil
}
