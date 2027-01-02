package dataset

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"

	"ptah.run/internal/datamask"
)

// hashDigits is the length of a HASH mask's output.
const hashDigits = 2 * sha256.Size

// The batch sizes of the questions and the writes a load sends: the most
// values one [Engine.Changes] call carries, and the most rows unpacked and
// handed to one [Engine.Insert] call.
const (
	checkBatchValues = 10_000
	loadBatchRows    = 1_000
)

// Plan is a dataset fitted to the tables of one database: the load order and,
// for each table, the rows to write. Only the values of generated reference
// columns are left for [Plan.Load], because they come from the parent rows the
// load has written.
type Plan struct {
	dataset *Dataset
	tables  []*plannedTable
	// skipped lists the files of a partial dataset whose table is not there.
	skipped []string
}

type plannedTable struct {
	source *sourceTable
	shape  Table
	// columns are the insert columns, and rows the values in that order.
	columns []string
	rows    []row
	// raw holds the selected CSV rows before masking, in the file's column
	// order, so a child can match its foreign keys against them, and lines
	// holds the file line of each. Both are nil for a generated table.
	raw   []row
	lines []int
	// references are the generated columns that draw from a parent.
	references []plannedReference
	record     TableRecord
}

type plannedReference struct {
	index          int
	column         string
	parent, target string
	spec           referenceSpec
	nullRate       float64
	// rng draws from source, whose state [plannedTable.batches] saves and
	// restores so a second pass over the rows draws the same values.
	source *rand.PCG
	rng    *rand.Rand
	// values are the parent values the column draws from, and cumulative
	// their zipf weights; [plannedReference.read] fills both when the load
	// reaches the table.
	values     []string
	cumulative []float64
}

// session is the engine and the transaction a plan asks its questions in.
type session struct {
	tx     *sql.Tx
	engine Engine
}

// classes asks the engine to compare tuples, and checks that it answered
// for each of them.
func (s session) classes(ctx context.Context, columns []Column, tuples [][]string) ([]int64, error) {
	if len(tuples) == 0 {
		return nil, nil
	}
	classes, err := s.engine.Classes(ctx, s.tx, columns, tuples)
	if err != nil {
		return nil, err
	}
	if len(classes) != len(tuples) {
		return nil, fmt.Errorf("the engine compared %d of %d values", len(classes), len(tuples))
	}
	return classes, nil
}

// Beginner opens the transaction a load runs in.
type Beginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// Apply loads d through engine in one transaction: it reads each table's shape,
// plans the rows, and writes them. A refusal, wrapping [ErrRefused], comes
// before the first row is written, except for a generated reference value its
// column would change, which is known only once the parent is written; any
// other failure rolls the transaction back. Either way no row stays behind.
// Every error of the transaction itself passes through [Engine.Redact].
func Apply(ctx context.Context, db Beginner, engine Engine, d *Dataset) (record Record, err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Record{}, fmt.Errorf("begin the dataset transaction: %w", engine.Redact(err))
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, engine.Redact(ignoreDone(tx.Rollback())))
		}
	}()
	if err := engine.Prepare(ctx, tx); err != nil {
		return Record{}, fmt.Errorf("prepare the dataset transaction: %w", err)
	}
	shapes := make(map[string]Table, len(d.tables))
	for _, name := range d.TableNames() {
		shape, err := engine.Describe(ctx, tx, name)
		if d.partial {
			if _, absent := errors.AsType[*NoTableError](err); absent {
				continue
			}
		}
		if err != nil {
			return Record{}, err
		}
		shapes[name] = shape
	}
	plan, err := d.Plan(ctx, tx, engine, shapes)
	if err != nil {
		return Record{}, err
	}
	record, err = plan.Load(ctx, tx, engine)
	if err != nil {
		return Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return Record{}, fmt.Errorf("commit the dataset: %w", engine.Redact(err))
	}
	return record, nil
}

func ignoreDone(err error) error {
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}

// Plan fits the dataset to shapes, which holds the shape of every table the
// manifest names, keyed by the name as the manifest writes it. It refuses,
// wrapping [ErrRefused], every shape the loader cannot honor and every value
// a column would store differently, and otherwise selects, masks and
// generates the rows in memory. It asks engine, in tx, to compare key values
// and to check values against their types, and writes nothing.
func (d *Dataset) Plan(ctx context.Context, tx *sql.Tx, engine Engine, shapes map[string]Table) (*Plan, error) {
	plan := &Plan{dataset: d}
	byName := make(map[string]*plannedTable)
	for _, source := range d.tables {
		shape, found := shapes[source.spec.Table]
		if !found && d.partial {
			plan.skipped = append(plan.skipped, source.spec.CSV)
			continue
		}
		if !found {
			return nil, fmt.Errorf("no shape for table %s", source.spec.Table)
		}
		if other, taken := byName[shape.Name]; taken {
			return nil, refusef("%s and %s name the same table %s", other.source.spec.Table, source.spec.Table, shape.Name)
		}
		planned := &plannedTable{source: source, shape: shape}
		byName[shape.Name] = planned
		plan.tables = append(plan.tables, planned)
	}
	if len(plan.tables) == 0 {
		return nil, refusef("no file names a table of the database: %s", strings.Join(plan.skipped, ", "))
	}
	for _, table := range plan.tables {
		if err := table.fit(d.partial, byName); err != nil {
			return nil, fmt.Errorf("table %s: %w", table.shape.Name, err)
		}
		if err := table.checkColumns(); err != nil {
			return nil, fmt.Errorf("table %s: %w", table.shape.Name, err)
		}
	}
	if err := checkForeignKeys(plan.tables, byName); err != nil {
		return nil, err
	}
	for _, table := range plan.tables {
		if err := table.checkKeys(byName); err != nil {
			return nil, fmt.Errorf("table %s: %w", table.shape.Name, err)
		}
	}
	ordered, err := loadOrder(plan.tables, byName)
	if err != nil {
		return nil, err
	}
	plan.tables = ordered
	s := session{tx: tx, engine: engine}
	for _, table := range plan.tables {
		var err error
		if table.source.spec.Generate != nil {
			err = table.generate(d.seed)
		} else {
			err = table.selectRows(ctx, s, d.seed, byName)
		}
		if err == nil {
			err = table.checkStored(ctx, s)
		}
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", table.shape.Name, err)
		}
	}
	return plan, nil
}

// fit completes the source of a [Definition] against the shape of its table. A
// manifest's source is complete as it is.
func (t *plannedTable) fit(partial bool, byName map[string]*plannedTable) error {
	generate := t.source.spec.Generate
	var err error
	switch {
	case generate != nil && generate.derive:
		t.source, err = t.source.derived(t.shape, func(name string) bool { return byName[name] != nil })
	case partial:
		t.source, err = t.source.fitted(t.shape)
	}
	return err
}

// Load writes the planned rows, parents first, in tx. It fills each generated
// reference column from the rows its parent holds at that point, the rows
// this load wrote included, and refuses a drawn value its column would store
// differently. Once every table is written it has the engine check the
// deferred constraints, then advances the sequences that number the written
// columns: a sequence does not roll back with the transaction, so it moves
// last.
func (p *Plan) Load(ctx context.Context, tx *sql.Tx, engine Engine) (Record, error) {
	record := Record{Manifest: p.dataset.path, SHA256: p.dataset.sha256, SnapshotSHA256: p.dataset.archiveDigest, Seed: p.dataset.seed, Skipped: p.skipped}
	for _, table := range p.tables {
		if err := table.load(ctx, tx, engine); err != nil {
			return Record{}, fmt.Errorf("load table %s: %w", table.shape.Name, err)
		}
		record.Tables = append(record.Tables, table.record)
	}
	if err := engine.Finish(ctx, tx); err != nil {
		return Record{}, fmt.Errorf("check the deferred constraints: %w", err)
	}
	for _, table := range p.tables {
		if err := engine.Advance(ctx, tx, table.shape, table.columns); err != nil {
			return Record{}, fmt.Errorf("advance the sequences of table %s: %w", table.shape.Name, err)
		}
	}
	return record, nil
}

// load writes the table's rows, drawing reference values as it goes. A row
// draws the same parent whatever batch it falls in, because each reference
// column draws from its own stream in row order.
func (t *plannedTable) load(ctx context.Context, tx *sql.Tx, engine Engine) error {
	for i := range t.references {
		if err := t.references[i].read(ctx, tx, engine); err != nil {
			return err
		}
	}
	stored, err := engine.Insert(ctx, tx, t.shape, t.columns, t.batches(ctx, session{tx: tx, engine: engine}))
	var drawn *drawError
	switch {
	case errors.As(err, &drawn):
		return drawn.err
	case err != nil:
		return t.locate(err)
	}
	t.record.RowsLoaded = stored
	t.record.RowsNotStored = len(t.rows) - stored
	return nil
}

// drawError carries a failure of [plannedTable.batches] through the engine,
// so the loader reports it as it is rather than as a statement's.
type drawError struct{ err error }

func (e *drawError) Error() string { return e.err.Error() }

func (e *drawError) Unwrap() error { return e.err }

// batches yields the table's rows in batches of loadBatchRows, with the
// reference values drawn and checked. Each pass starts from the first row
// with every reference stream where the first pass found it, so an engine
// that writes the rows again after a rollback writes the values it wrote the
// first time.
func (t *plannedTable) batches(ctx context.Context, s session) iter.Seq2[[][]sql.NullString, error] {
	states := make([]rand.PCG, len(t.references))
	for i := range t.references {
		states[i] = *t.references[i].source
	}
	return func(yield func([][]sql.NullString, error) bool) {
		for i := range t.references {
			*t.references[i].source = states[i]
		}
		batch := make([][]sql.NullString, 0, min(loadBatchRows, len(t.rows)))
		for start := 0; start < len(t.rows); start += loadBatchRows {
			batch = batch[:0]
			for _, packed := range t.rows[start:min(start+loadBatchRows, len(t.rows))] {
				batch = append(batch, packed.values())
			}
			for i := range t.references {
				err := t.references[i].draw(batch)
				if err == nil {
					err = t.checkDrawn(ctx, s, &t.references[i], start, batch)
				}
				if err != nil {
					yield(nil, &drawError{err: err})
					return
				}
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
}

// locate names the file lines, or the generated rows, of a statement the
// engine refused: the row it found, a row among those the statement carried
// when it found none, or the statement itself when no value caused the
// failure.
func (t *plannedTable) locate(err error) error {
	var rowErr *RowError
	if !errors.As(err, &rowErr) || rowErr.First < 0 || rowErr.Last < rowErr.First || rowErr.Last >= len(t.rows) {
		return err
	}
	first, last := rowErr.First, rowErr.Last
	switch {
	case rowErr.Statement && t.lines == nil:
		return fmt.Errorf("the statement carrying generated rows %d to %d: %w", first+1, last+1, rowErr.Err)
	case rowErr.Statement:
		lines := t.lines[first : last+1]
		return fmt.Errorf("%s: the statement carrying lines %d to %d: %w", t.source.spec.CSV, slices.Min(lines),
			slices.Max(lines), rowErr.Err)
	case t.lines == nil && first == last:
		return fmt.Errorf("generated row %d: %w", first+1, rowErr.Err)
	case t.lines == nil:
		return fmt.Errorf("a row among generated rows %d to %d: %w", first+1, last+1, rowErr.Err)
	case first == last:
		return fmt.Errorf("%s line %d: %w", t.source.spec.CSV, t.lines[first], rowErr.Err)
	}
	lines := t.lines[first : last+1]
	return fmt.Errorf("%s: a row between lines %d and %d: %w", t.source.spec.CSV, slices.Min(lines), slices.Max(lines), rowErr.Err)
}

// located returns the index a [RowError] names, with its cause, when it names
// one value among size that caused the failure, and a nil cause otherwise.
func located(err error, size int) (int, error) {
	var rowErr *RowError
	if !errors.As(err, &rowErr) || rowErr.Statement || rowErr.First != rowErr.Last || rowErr.First < 0 || rowErr.First >= size {
		return 0, nil
	}
	return rowErr.First, rowErr.Err
}

// read reads the parent values the column draws from.
func (r *plannedReference) read(ctx context.Context, tx *sql.Tx, engine Engine) error {
	values, err := engine.Values(ctx, tx, r.parent, r.target, MaxTableRows+1)
	if err != nil {
		return fmt.Errorf("read the rows column %s references: %w", r.column, err)
	}
	if len(values) > MaxTableRows {
		return fmt.Errorf("column %s references %s, which holds more than %d rows", r.column, r.parent, MaxTableRows)
	}
	r.values = values
	if r.spec.Distribution == distributionZipf && len(values) > 1 {
		r.cumulative = zipfWeights(len(values), r.spec.S)
	}
	return nil
}

// draw fills the reference column of each row of batch, in order.
func (r *plannedReference) draw(batch [][]sql.NullString) error {
	for _, row := range batch {
		if r.nullRate > 0 && r.rng.Float64() < r.nullRate {
			continue
		}
		if len(r.values) == 0 {
			return fmt.Errorf("column %s references %s, which holds no row", r.column, r.parent)
		}
		index := 0
		switch {
		case r.cumulative != nil:
			index, _ = slices.BinarySearch(r.cumulative, r.rng.Float64()*r.cumulative[len(r.cumulative)-1])
			index = min(index, len(r.values)-1)
		case len(r.values) > 1:
			index = r.rng.IntN(len(r.values))
		}
		row[r.index] = sql.NullString{String: r.values[index], Valid: true}
	}
	return nil
}

// checkStored refuses a value its column would store as a different value,
// asking the engine about every checked column the plan writes. A reference
// column is left out here because its values are drawn only when the load
// reaches the table; [plannedTable.checkDrawn] checks them against this
// column, whose type can be narrower than the parent's.
func (t *plannedTable) checkStored(ctx context.Context, s session) error {
	for index, name := range t.columns {
		column, _ := t.column(name)
		if slices.ContainsFunc(t.references, func(r plannedReference) bool { return r.index == index }) {
			continue
		}
		if column.NotNull && column.HasDefault {
			if err := t.checkDefaulted(column, index); err != nil {
				return err
			}
		}
		if !column.Checked() {
			continue
		}
		values := make([]string, 0, min(checkBatchValues, len(t.rows)))
		owners := make([]int, 0, cap(values))
		for i, packed := range t.rows {
			if value := packed.value(index); value.Valid {
				values = append(values, value.String)
				owners = append(owners, i)
			}
			if len(values) < checkBatchValues && i < len(t.rows)-1 {
				continue
			}
			if err := t.checkBatch(ctx, s, column, values, owners); err != nil {
				return err
			}
			values, owners = values[:0], owners[:0]
		}
	}
	return nil
}

// checkDefaulted refuses an empty value in a NOT NULL column with a default:
// an insert that names the column writes NULL rather than the default, and
// the column refuses it. Leaving the column out of the file is what takes
// the default, so the refusal says so, and for an identity column or a
// sequence default that the server numbers the rows. Only a file can hold
// one, since a generated NOT NULL column takes no null_rate.
func (t *plannedTable) checkDefaulted(column Column, index int) error {
	for i, packed := range t.rows {
		if packed.value(index).Valid {
			continue
		}
		if column.UniqueDefault {
			return refusef("%s: column %s is numbered by the server and the value is empty; "+
				"leave the column out of the file so the server numbers the rows, or fill it", t.place(i), column.Name)
		}
		return refusef("%s: column %s is NOT NULL with a default and the value is empty; "+
			"leave the column out of the file so the server writes its default, or fill it", t.place(i), column.Name)
	}
	return nil
}

func (t *plannedTable) checkBatch(ctx context.Context, s session, column Column, values []string, owners []int) error {
	if len(values) == 0 {
		return nil
	}
	changed, err := s.engine.Changes(ctx, s.tx, column, values)
	if index, cause := located(err, len(owners)); cause != nil {
		return fmt.Errorf("%s: column %s: %w", t.place(owners[index]), column.Name, cause)
	}
	if err != nil {
		return fmt.Errorf("check column %s against type %s: %w", column.Name, column.Type, err)
	}
	if len(changed) == 0 {
		return nil
	}
	if changed[0].Index < 0 || changed[0].Index >= len(owners) {
		return fmt.Errorf("the engine named value %d of %d", changed[0].Index, len(owners))
	}
	return refusef("%s: column %s: %s", t.place(owners[changed[0].Index]), column.Name, changed[0].Reason)
}

// place names a planned row: its file line, or its generated row number.
func (t *plannedTable) place(row int) string {
	if t.lines == nil {
		return fmt.Sprintf("generated row %d", row+1)
	}
	return fmt.Sprintf("%s line %d", t.source.spec.CSV, t.lines[row])
}

// checkDrawn refuses a value a reference column drew that the column would
// store differently from the parent's text: a child numeric(10,2) drawing
// 1.2345 from a numeric(12,4) parent would store 1.23, which names another
// parent or none. The batch starts at row offset.
func (t *plannedTable) checkDrawn(ctx context.Context, s session, r *plannedReference, offset int, batch [][]sql.NullString) error {
	column, _ := t.column(r.column)
	if !column.Checked() {
		return nil
	}
	values := make([]string, 0, len(batch))
	owners := make([]int, 0, len(batch))
	for i, row := range batch {
		if row[r.index].Valid {
			values = append(values, row[r.index].String)
			owners = append(owners, offset+i)
		}
	}
	if len(values) == 0 {
		return nil
	}
	changed, err := s.engine.Changes(ctx, s.tx, column, values)
	if index, cause := located(err, len(owners)); cause != nil {
		return fmt.Errorf("generated row %d: column %s, drawn from %s: %w", owners[index]+1, column.Name, r.parent, cause)
	}
	if err != nil {
		return fmt.Errorf("check column %s against type %s: %w", column.Name, column.Type, err)
	}
	if len(changed) == 0 {
		return nil
	}
	if changed[0].Index < 0 || changed[0].Index >= len(owners) {
		return fmt.Errorf("the engine named value %d of %d", changed[0].Index, len(owners))
	}
	return refusef("generated row %d: column %s, drawn from %s.%s: %s", owners[changed[0].Index]+1, column.Name,
		r.parent, r.target, changed[0].Reason)
}

func (t *plannedTable) column(name string) (Column, bool) {
	index := slices.IndexFunc(t.shape.Columns, func(column Column) bool { return column.Name == name })
	if index < 0 {
		return Column{}, false
	}
	return t.shape.Columns[index], true
}

// columnsNamed returns the shapes of the named columns, in order.
func (t *plannedTable) columnsNamed(names []string) []Column {
	columns := make([]Column, 0, len(names))
	for _, name := range names {
		column, _ := t.column(name)
		columns = append(columns, column)
	}
	return columns
}

// populated reports whether the dataset writes a column of the table.
func (t *plannedTable) populated(name string) bool {
	if t.source.spec.Generate != nil {
		return slices.ContainsFunc(t.source.spec.Generate.Columns, func(c columnSpec) bool { return c.Column == name })
	}
	return slices.Contains(t.source.header, name)
}

// maskOf returns the mask covering a CSV column, or nil.
func (t *plannedTable) maskOf(name string) *datamask.Mask {
	for i := range t.source.masks {
		if slices.Contains(t.source.masks[i].Columns, name) {
			return &t.source.masks[i]
		}
	}
	return nil
}

// checkColumns refuses a column the table does not have or cannot take, and a
// required column the dataset leaves without a value.
func (t *plannedTable) checkColumns() error {
	var written []string
	if spec := t.source.spec.Generate; spec != nil {
		for _, generated := range spec.Columns {
			written = append(written, generated.Column)
		}
	} else {
		written = t.source.header
	}
	for _, name := range written {
		column, found := t.column(name)
		switch {
		case !found:
			return refusef("the table has no column %s", name)
		case column.Computed:
			return refusef("column %s is computed by the server, and an insert cannot name it", name)
		}
	}
	for _, column := range t.shape.Columns {
		if column.NotNull && !column.HasDefault && !column.Computed && !slices.Contains(written, column.Name) {
			return refusef("column %s is NOT NULL, has no default, and the dataset gives it no value", column.Name)
		}
	}
	for _, mask := range t.source.masks {
		for _, name := range mask.Columns {
			column, _ := t.column(name)
			if column.Kind != KindText {
				return refusef("a %s mask writes text, and column %s has type %s", mask.Method, name, column.Type)
			}
		}
	}
	if spec := t.source.spec.Generate; spec != nil {
		for _, generated := range spec.Columns {
			column, _ := t.column(generated.Column)
			if err := checkGenerator(generated, column); err != nil {
				return fmt.Errorf("column %s: %w", generated.Column, err)
			}
		}
	}
	return nil
}

// generatorKinds lists the column kinds each generator writes.
var generatorKinds = map[string][]Kind{
	"sequence":  {KindInteger, KindText},
	"uniform":   {KindInteger, KindNumeric, KindDate, KindTimestamp},
	"normal":    {KindInteger, KindNumeric},
	"choice":    {KindInteger, KindNumeric, KindText, KindBoolean, KindDate, KindTimestamp, KindUUID, KindEnum},
	"text":      {KindText},
	"uuid":      {KindUUID},
	"reference": nil,
}

func checkGenerator(spec columnSpec, column Column) error {
	name, _ := spec.generator()
	if kinds := generatorKinds[name]; kinds != nil && !slices.Contains(kinds, column.Kind) {
		return refusef("%s does not write type %s; it writes %s", name, column.Type, kindList(kinds))
	}
	if spec.NullRate > 0 && column.NotNull {
		return refusef("null_rate makes NULLs, and the column is NOT NULL")
	}
	switch {
	case spec.Sequence != nil && spec.Sequence.Prefix != "" && column.Kind != KindText:
		return refusef("sequence.prefix applies to a text column, and the column has type %s", column.Type)
	case spec.Text != nil && column.MaxLength > 0 && spec.Text.Length > column.MaxLength:
		return refusef("text.length %d is longer than the column's %d characters", spec.Text.Length, column.MaxLength)
	case spec.Uniform != nil:
		_, _, err := uniformBounds(spec.Uniform, column.Kind)
		return err
	}
	return nil
}

func kindList(kinds []Kind) string {
	names := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		names = append(names, string(kind))
	}
	return strings.Join(names, ", ")
}

// keyColumns lists the columns of the table that take part in a key: a
// primary key, a unique index, or a foreign key on either side.
func (t *plannedTable) keyColumns(byName map[string]*plannedTable) map[string]bool {
	columns := make(map[string]bool)
	for _, key := range t.shape.Keys {
		for _, column := range key.Columns {
			columns[column] = true
		}
	}
	for _, foreign := range t.shape.ForeignKeys {
		for _, column := range foreign.Columns {
			columns[column] = true
		}
	}
	for _, other := range byName {
		for _, foreign := range other.shape.ForeignKeys {
			if foreign.Parent != t.shape.Name {
				continue
			}
			for _, column := range foreign.ParentColumns {
				columns[column] = true
			}
		}
	}
	return columns
}

// checkKeys refuses a mask or a generator that could break a key.
func (t *plannedTable) checkKeys(byName map[string]*plannedTable) error {
	keyed := t.keyColumns(byName)
	conditional := slices.IndexFunc(t.shape.Keys, func(key Key) bool { return key.Conditional })
	if spec := t.source.spec.Generate; spec != nil {
		if conditional >= 0 {
			return refusef("unique index %s has a predicate or an expression, which generated rows cannot be checked against",
				t.shape.Keys[conditional].Name)
		}
		return t.checkGeneratedKeys(spec)
	}
	if len(t.source.masks) > 0 && conditional >= 0 {
		return refusef("unique index %s has a predicate or an expression, which masked rows cannot be checked against",
			t.shape.Keys[conditional].Name)
	}
	for _, mask := range t.source.masks {
		for _, name := range mask.Columns {
			if !keyed[name] {
				continue
			}
			column, _ := t.column(name)
			folding := slices.IndexFunc(t.shape.Keys, func(key Key) bool {
				return key.Nondeterministic && slices.Contains(key.Columns, name)
			})
			switch {
			case mask.Method != datamask.Hash:
				return refusef("column %s is part of a key, and a %s mask can give two rows one value; mask it with HASH",
					name, mask.Method)
			case column.MaxLength > 0 && column.MaxLength < hashDigits:
				return refusef("column %s is part of a key, and its %d characters cannot hold the %d digits of a HASH mask",
					name, column.MaxLength, hashDigits)
			case column.Nondeterministic:
				return refusef("column %s is part of a key, and its collation %s is nondeterministic: "+
					"two values it holds equal can differ in bytes, and a mask gives them different values",
					name, column.Collation)
			case folding >= 0:
				return refusef("column %s is part of key %s, whose collation is nondeterministic: "+
					"two values it holds equal can differ in bytes, and a mask gives them different values",
					name, t.shape.Keys[folding].Name)
			}
		}
	}
	return nil
}

// checkGeneratedKeys refuses a unique key no generated or server-filled
// column makes unique, and a foreign key column not generated by reference.
func (t *plannedTable) checkGeneratedKeys(spec *generateSpec) error {
	generator := make(map[string]columnSpec)
	for _, column := range spec.Columns {
		generator[column.Column] = column
	}
	for _, key := range t.shape.Keys {
		unique := slices.ContainsFunc(key.Columns, func(name string) bool {
			if column, found := generator[name]; found {
				// The server checks the values of an expression.
				return column.Sequence != nil || column.UUID != nil || column.expression != nil
			}
			column, _ := t.column(name)
			return column.UniqueDefault
		})
		if !unique {
			return refusef("key %s needs a column generated by sequence or uuid, or an omitted identity column", key.Name)
		}
	}
	for _, column := range spec.Columns {
		if column.Reference == nil {
			continue
		}
		foreign := slices.IndexFunc(t.shape.ForeignKeys, func(key ForeignKey) bool {
			return len(key.Columns) == 1 && key.Columns[0] == column.Column
		})
		if foreign < 0 {
			return refusef("column %s is generated by reference, and no single-column foreign key starts at it", column.Column)
		}
	}
	for _, foreign := range t.shape.ForeignKeys {
		for _, name := range foreign.Columns {
			column, found := generator[name]
			if found && (column.Reference == nil && column.expression == nil || len(foreign.Columns) > 1) {
				return refusef("column %s is in foreign key %s; generate it with reference, which draws a single column from the parent",
					name, foreign.Name)
			}
		}
	}
	return nil
}

// checkForeignKeys refuses a foreign key that sampling or masking would
// break.
func checkForeignKeys(tables []*plannedTable, byName map[string]*plannedTable) error {
	for _, child := range tables {
		for _, foreign := range child.shape.ForeignKeys {
			if !slices.ContainsFunc(foreign.Columns, child.populated) {
				continue
			}
			if err := child.checkForeignKey(foreign, byName); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *plannedTable) checkForeignKey(foreign ForeignKey, byName map[string]*plannedTable) error {
	parent, inDataset := byName[foreign.Parent]
	switch {
	case !inDataset:
		if masked := slices.IndexFunc(foreign.Columns, func(name string) bool { return t.maskOf(name) != nil }); masked >= 0 {
			return refusef("%s.%s is masked, and %s references %s, which the dataset does not load; "+
				"a masked value names no row the table already holds", t.shape.Name, foreign.Columns[masked],
				foreign.Name, foreign.Parent)
		}
		return nil
	case parent == t:
		return refusef("table %s references itself through %s, and the loader does not order rows within a table",
			t.shape.Name, foreign.Name)
	case t.source.spec.Generate != nil:
		return nil
	case parent.source.spec.Generate != nil:
		return refusef("table %s reads %s from a file, and its parent %s is generated; generate the child with reference",
			t.shape.Name, foreign.Name, parent.shape.Name)
	}
	for i, name := range foreign.Columns {
		target := foreign.ParentColumns[i]
		if !parent.populated(target) {
			return refusef("%s references %s.%s, which the parent's file does not hold", foreign.Name, parent.shape.Name, target)
		}
		if !sameMask(t.maskOf(name), parent.maskOf(target)) {
			return refusef("%s.%s references %s.%s, and the two are masked differently; "+
				"give both the same HASH mask and salt, or mask neither",
				t.shape.Name, name, parent.shape.Name, target)
		}
	}
	return nil
}

// sameMask reports whether two columns are masked alike, so a value equal on
// both sides before masking stays equal after it.
func sameMask(a, b *datamask.Mask) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Method == b.Method && a.Salt == b.Salt && a.Token == b.Token && a.KeepRight == b.KeepRight &&
		a.Match == b.Match && a.With == b.With
}

// loadOrder sorts the tables parents first, keeping manifest order where the
// foreign keys leave a choice, and refuses a cycle.
func loadOrder(tables []*plannedTable, byName map[string]*plannedTable) ([]*plannedTable, error) {
	parents := make(map[*plannedTable][]*plannedTable)
	for _, child := range tables {
		for _, foreign := range child.shape.ForeignKeys {
			parent, found := byName[foreign.Parent]
			if found && parent != child && slices.ContainsFunc(foreign.Columns, child.populated) {
				parents[child] = append(parents[child], parent)
			}
		}
	}
	ordered := make([]*plannedTable, 0, len(tables))
	placed := make(map[*plannedTable]bool)
	for len(ordered) < len(tables) {
		next := slices.IndexFunc(tables, func(table *plannedTable) bool {
			return !placed[table] && !slices.ContainsFunc(parents[table], func(parent *plannedTable) bool { return !placed[parent] })
		})
		if next < 0 {
			var cycle []string
			for _, table := range tables {
				if !placed[table] {
					cycle = append(cycle, table.shape.Name)
				}
			}
			return nil, refusef("the foreign keys between %s form a cycle, and the loader writes parents first",
				strings.Join(cycle, ", "))
		}
		placed[tables[next]] = true
		ordered = append(ordered, tables[next])
	}
	return ordered, nil
}
