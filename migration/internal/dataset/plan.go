package dataset

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"ptah.run/internal/datamask"
)

// hashDigits is the length of a HASH mask's output.
const hashDigits = 2 * sha256.Size

// Plan is a dataset fitted to the tables of one database: the load order and,
// for each table, the rows to write. Only the values of generated reference
// columns are left for [Plan.Load], because they come from the parent rows the
// load has written.
type Plan struct {
	dataset *Dataset
	tables  []*plannedTable
}

type plannedTable struct {
	source *sourceTable
	shape  Table
	// columns are the insert columns, and rows the values in that order.
	columns []string
	rows    [][]sql.NullString
	// raw holds the selected CSV rows before masking, in the file's column
	// order, so a child can match its foreign keys against them.
	raw [][]sql.NullString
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
	rng            *rand.Rand
}

// Beginner opens the transaction a load runs in.
type Beginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// Apply loads d through engine in one transaction: it reads each table's shape,
// plans the rows, and writes them. A refusal, wrapping [ErrRefused], comes
// before the first row is written; any other failure rolls the transaction
// back. Either way no row stays behind.
func Apply(ctx context.Context, db Beginner, engine Engine, d *Dataset) (record Record, err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Record{}, fmt.Errorf("begin the dataset transaction: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, ignoreDone(tx.Rollback()))
		}
	}()
	shapes := make(map[string]Table, len(d.tables))
	for _, name := range d.TableNames() {
		shape, err := engine.Describe(ctx, tx, name)
		if err != nil {
			return Record{}, err
		}
		shapes[name] = shape
	}
	plan, err := d.Plan(shapes)
	if err != nil {
		return Record{}, err
	}
	record, err = plan.Load(ctx, tx, engine)
	if err != nil {
		return Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return Record{}, fmt.Errorf("commit the dataset: %w", err)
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
// wrapping [ErrRefused], every shape the loader cannot honor, and otherwise
// selects, masks and generates the rows in memory.
func (d *Dataset) Plan(shapes map[string]Table) (*Plan, error) {
	plan := &Plan{dataset: d}
	byName := make(map[string]*plannedTable)
	for _, source := range d.tables {
		shape, found := shapes[source.spec.Table]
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
	for _, table := range plan.tables {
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
	for _, table := range plan.tables {
		var err error
		if table.source.spec.Generate != nil {
			err = table.generate(d.seed)
		} else {
			err = table.selectRows(d.seed, byName)
		}
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", table.shape.Name, err)
		}
	}
	return plan, nil
}

// Load writes the planned rows, parents first, in tx. It fills each generated
// reference column from the rows its parent holds at that point, the rows
// this load wrote included.
func (p *Plan) Load(ctx context.Context, tx *sql.Tx, engine Engine) (Record, error) {
	record := Record{Manifest: p.dataset.path, SHA256: p.dataset.sha256, Seed: p.dataset.seed}
	for _, table := range p.tables {
		for _, reference := range table.references {
			if err := reference.fill(ctx, tx, engine, table.rows); err != nil {
				return Record{}, fmt.Errorf("table %s: %w", table.shape.Name, err)
			}
		}
		if err := engine.Insert(ctx, tx, table.shape, table.columns, table.rows); err != nil {
			return Record{}, fmt.Errorf("load table %s: %w", table.shape.Name, err)
		}
		table.record.RowsLoaded = len(table.rows)
		record.Tables = append(record.Tables, table.record)
	}
	return record, nil
}

func (r *plannedReference) fill(ctx context.Context, tx *sql.Tx, engine Engine, rows [][]sql.NullString) error {
	values, err := engine.Values(ctx, tx, r.parent, r.target, MaxTableRows+1)
	if err != nil {
		return fmt.Errorf("read the rows column %s references: %w", r.column, err)
	}
	if len(values) > MaxTableRows {
		return fmt.Errorf("column %s references %s, which holds more than %d rows", r.column, r.parent, MaxTableRows)
	}
	var cumulative []float64
	if r.spec.Distribution == distributionZipf && len(values) > 1 {
		cumulative = zipfWeights(len(values), r.spec.S)
	}
	for _, row := range rows {
		if r.nullRate > 0 && r.rng.Float64() < r.nullRate {
			continue
		}
		if len(values) == 0 {
			return fmt.Errorf("column %s references %s, which holds no row", r.column, r.parent)
		}
		index := 0
		switch {
		case cumulative != nil:
			index, _ = slices.BinarySearch(cumulative, r.rng.Float64()*cumulative[len(cumulative)-1])
			index = min(index, len(values)-1)
		case len(values) > 1:
			index = r.rng.IntN(len(values))
		}
		row[r.index] = sql.NullString{String: values[index], Valid: true}
	}
	return nil
}

func (t *plannedTable) column(name string) (Column, bool) {
	index := slices.IndexFunc(t.shape.Columns, func(column Column) bool { return column.Name == name })
	if index < 0 {
		return Column{}, false
	}
	return t.shape.Columns[index], true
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
	"choice":    {KindInteger, KindNumeric, KindText, KindBoolean, KindDate, KindTimestamp, KindUUID},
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
			if mask.Method != datamask.Hash {
				return refusef("column %s is part of a key, and a %s mask can give two rows one value; mask it with HASH",
					name, mask.Method)
			}
			if column.MaxLength > 0 && column.MaxLength < hashDigits {
				return refusef("column %s is part of a key, and its %d characters cannot hold the %d digits of a HASH mask",
					name, column.MaxLength, hashDigits)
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
				return column.Sequence != nil || column.UUID != nil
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
			if found && (column.Reference == nil || len(foreign.Columns) > 1) {
				return refusef("column %s is in foreign key %s; generate it with reference, which draws a single column from the parent",
					name, foreign.Name)
			}
		}
	}
	return nil
}

// checkForeignKeys refuses a foreign key between dataset tables that sampling
// or masking would break.
func checkForeignKeys(tables []*plannedTable, byName map[string]*plannedTable) error {
	for _, child := range tables {
		for _, foreign := range child.shape.ForeignKeys {
			parent, inDataset := byName[foreign.Parent]
			if !inDataset || !slices.ContainsFunc(foreign.Columns, child.populated) {
				continue
			}
			if parent == child {
				return refusef("table %s references itself through %s, and the loader does not order rows within a table",
					child.shape.Name, foreign.Name)
			}
			if child.source.spec.Generate != nil {
				continue
			}
			if parent.source.spec.Generate != nil {
				return refusef("table %s reads %s from a file, and its parent %s is generated; generate the child with reference",
					child.shape.Name, foreign.Name, parent.shape.Name)
			}
			for i, name := range foreign.Columns {
				target := foreign.ParentColumns[i]
				if !parent.populated(target) {
					return refusef("%s references %s.%s, which the parent's file does not hold", foreign.Name, parent.shape.Name, target)
				}
				if !sameMask(child.maskOf(name), parent.maskOf(target)) {
					return refusef("%s.%s references %s.%s, and the two are masked differently; "+
						"give both the same HASH mask and salt, or mask neither",
						child.shape.Name, name, parent.shape.Name, target)
				}
			}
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

// selectRows keeps the rows of a CSV table whose parents were kept, samples
// them repeatably, and masks them.
func (t *plannedTable) selectRows(seed int64, byName map[string]*plannedTable) error {
	source := t.source
	t.columns = source.header
	t.record = TableRecord{
		Table: t.shape.Name, Source: "csv", File: source.spec.CSV, FileSHA256: source.sha256,
		RowsRead: len(source.rows), Sample: source.spec.Sample.rule(), Masks: maskRecords(source.masks),
	}
	if err := t.checkUnique(source.rows, source.line); err != nil {
		return err
	}
	candidates, err := t.withParents(byName)
	if err != nil {
		return err
	}
	t.record.RowsWithoutParent = len(source.rows) - len(candidates)
	keyIndexes := t.selectionKey()
	type ranked struct {
		index int
		key   []byte
		rank  uint64
	}
	rankedRows := make([]ranked, 0, len(candidates))
	occurrences := make(map[string]int)
	for _, index := range candidates {
		key := encodeKey(source.rows[index], keyIndexes)
		if keyIndexes == nil {
			// Identical rows are told apart by how many came before, which
			// no file order changes.
			occurrences[string(key)]++
			key = binary.AppendVarint(key, int64(occurrences[string(key)]))
		}
		rankedRows = append(rankedRows, ranked{index: index, key: key, rank: rank(seed, t.shape.Name, key)})
	}
	slices.SortFunc(rankedRows, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), strings.Compare(string(a.key), string(b.key)))
	})
	keep := len(rankedRows)
	switch sample := source.spec.Sample; {
	case sample == nil:
	case sample.Rows != nil:
		keep = min(keep, *sample.Rows)
	default:
		limit := *sample.Fraction * math.Exp2(64)
		keep = slices.IndexFunc(rankedRows, func(row ranked) bool { return float64(row.rank) >= limit })
		if keep < 0 {
			keep = len(rankedRows)
		}
	}
	selected := rankedRows[:keep]
	// Written in key order, so the same rows are written in the same order
	// whatever order the file holds them in.
	slices.SortFunc(selected, func(a, b ranked) int { return strings.Compare(string(a.key), string(b.key)) })
	lines := make([]int, 0, len(selected))
	for _, row := range selected {
		t.raw = append(t.raw, source.rows[row.index])
		lines = append(lines, source.line[row.index])
	}
	return t.mask(lines)
}

// mask applies the table's masks to the selected rows and checks that every
// masked value fits its column. The keys need no second check: a key column
// takes only HASH, which gives distinct values distinct digests.
func (t *plannedTable) mask(lines []int) error {
	t.rows = make([][]sql.NullString, 0, len(t.raw))
	for i, raw := range t.raw {
		row := slices.Clone(raw)
		for index, name := range t.columns {
			mask := t.maskOf(name)
			if mask == nil || !row[index].Valid {
				continue
			}
			row[index].String = mask.Apply(row[index].String)
			if column, _ := t.column(name); column.MaxLength > 0 && utf8.RuneCountInString(row[index].String) > column.MaxLength {
				return refusef("line %d: the %s mask makes column %s longer than its %d characters",
					lines[i], mask.Method, name, column.MaxLength)
			}
		}
		t.rows = append(t.rows, row)
	}
	return nil
}

// checkUnique refuses two rows that share a value of a key whose columns the
// file holds. A key with a NULL in it does not collide, as in SQL.
func (t *plannedTable) checkUnique(rows [][]sql.NullString, lines []int) error {
	for _, key := range t.shape.Keys {
		if key.Conditional {
			continue
		}
		indexes := t.headerIndexes(key.Columns)
		if indexes == nil {
			continue
		}
		seen := make(map[string]int)
		for i, row := range rows {
			if slices.ContainsFunc(indexes, func(index int) bool { return !row[index].Valid }) {
				continue
			}
			encoded := string(encodeKey(row, indexes))
			if first, taken := seen[encoded]; taken {
				return refusef("%s lines %d and %d have the same value of key %s", t.source.spec.CSV, lines[first], lines[i], key.Name)
			}
			seen[encoded] = i
		}
	}
	return nil
}

// headerIndexes maps columns to their positions in the file, or returns nil
// when the file lacks one of them.
func (t *plannedTable) headerIndexes(columns []string) []int {
	indexes := make([]int, 0, len(columns))
	for _, name := range columns {
		index := slices.Index(t.source.header, name)
		if index < 0 {
			return nil
		}
		indexes = append(indexes, index)
	}
	return indexes
}

// selectionKey picks the columns that identify a row for selection: the
// primary key, else a unique key of NOT NULL columns, else nil for the whole
// row.
func (t *plannedTable) selectionKey() []int {
	keys := slices.Clone(t.shape.Keys)
	slices.SortStableFunc(keys, func(a, b Key) int {
		if a.Primary == b.Primary {
			return 0
		}
		if a.Primary {
			return -1
		}
		return 1
	})
	for _, key := range keys {
		if key.Conditional {
			continue
		}
		notNull := !slices.ContainsFunc(key.Columns, func(name string) bool {
			column, _ := t.column(name)
			return !column.NotNull
		})
		if indexes := t.headerIndexes(key.Columns); indexes != nil && notNull {
			return indexes
		}
	}
	return nil
}

// withParents returns the indexes of the file rows whose foreign keys into
// other dataset tables are NULL or name a kept parent row.
func (t *plannedTable) withParents(byName map[string]*plannedTable) ([]int, error) {
	type check struct {
		indexes []int
		kept    map[string]bool
	}
	var checks []check
	for _, foreign := range t.shape.ForeignKeys {
		parent, inDataset := byName[foreign.Parent]
		if !inDataset || parent == t {
			continue
		}
		indexes := t.headerIndexes(foreign.Columns)
		if indexes == nil {
			continue
		}
		targets := parent.headerIndexes(foreign.ParentColumns)
		kept := make(map[string]bool, len(parent.raw))
		for _, row := range parent.raw {
			kept[string(encodeKey(row, targets))] = true
		}
		checks = append(checks, check{indexes: indexes, kept: kept})
	}
	candidates := make([]int, 0, len(t.source.rows))
	for index, row := range t.source.rows {
		orphan := slices.ContainsFunc(checks, func(c check) bool {
			if slices.ContainsFunc(c.indexes, func(i int) bool { return !row[i].Valid }) {
				return false
			}
			return !c.kept[string(encodeKey(row, c.indexes))]
		})
		if !orphan {
			candidates = append(candidates, index)
		}
	}
	return candidates, nil
}

// encodeKey encodes the values at indexes, or the whole row when indexes is
// nil, so two tuples encode alike only when every value matches.
func encodeKey(row []sql.NullString, indexes []int) []byte {
	if indexes == nil {
		indexes = make([]int, len(row))
		for i := range row {
			indexes[i] = i
		}
	}
	var key []byte
	for _, index := range indexes {
		if !row[index].Valid {
			key = append(key, 0)
			continue
		}
		key = append(key, 1)
		key = binary.AppendUvarint(key, uint64(len(row[index].String)))
		key = append(key, row[index].String...)
	}
	return key
}

// rank is a row's place in the selection: a keyed digest of the table and the
// row key, so the seed decides the order and the file does not.
func rank(seed int64, table string, key []byte) uint64 {
	mac := hmac.New(sha256.New, binary.AppendVarint(nil, seed))
	mac.Write([]byte(table))
	mac.Write([]byte{0})
	mac.Write(key)
	return binary.BigEndian.Uint64(mac.Sum(nil))
}

func maskRecords(masks []datamask.Mask) []MaskRecord {
	records := make([]MaskRecord, 0, len(masks))
	for _, mask := range masks {
		record := MaskRecord{Columns: slices.Clone(mask.Columns), Method: string(mask.Method)}
		if mask.Method == datamask.Partial {
			record.KeepRight = mask.KeepRight
		}
		records = append(records, record)
	}
	return records
}

// columnStream is the random stream of one generated column. It depends on
// the seed, the table and the column alone, so adding a column to a manifest
// leaves the values of the others as they were.
func columnStream(seed int64, table, column string) *rand.Rand {
	name := binary.AppendVarint(nil, seed)
	name = append(name, table...)
	name = append(name, 0)
	name = append(name, column...)
	first, second := fnv.New64a(), fnv.New64()
	first.Write(name)
	second.Write(name)
	// #nosec G404 -- a seeded stream is the point: the same manifest generates the same rows, and no value here is a secret.
	return rand.New(rand.NewPCG(first.Sum64(), second.Sum64()))
}

// zipfWeights returns the cumulative weights of the ranks 0 to n-1 of a zipf
// distribution with skew s, where rank k weighs 1/(k+1)^s. A draw is the
// first rank whose cumulative weight reaches a uniform point below the total.
func zipfWeights(n int, s float64) []float64 {
	cumulative := make([]float64, n)
	total := 0.0
	for k := range n {
		total += math.Pow(float64(k+1), -s)
		cumulative[k] = total
	}
	return cumulative
}

// generate builds the rows of a generated table, except reference values.
func (t *plannedTable) generate(seed int64) error {
	spec := t.source.spec.Generate
	t.record = TableRecord{Table: t.shape.Name, Source: "generate", RowsRead: spec.Rows}
	t.rows = make([][]sql.NullString, spec.Rows)
	for i := range t.rows {
		t.rows[i] = make([]sql.NullString, len(spec.Columns))
	}
	for index, columnSpec := range spec.Columns {
		t.columns = append(t.columns, columnSpec.Column)
		column, _ := t.column(columnSpec.Column)
		stream := columnStream(seed, t.shape.Name, columnSpec.Column)
		if columnSpec.Reference != nil {
			foreign := slices.IndexFunc(t.shape.ForeignKeys, func(key ForeignKey) bool {
				return len(key.Columns) == 1 && key.Columns[0] == columnSpec.Column
			})
			t.references = append(t.references, plannedReference{
				index: index, column: columnSpec.Column,
				parent: t.shape.ForeignKeys[foreign].Parent, target: t.shape.ForeignKeys[foreign].ParentColumns[0],
				spec: *columnSpec.Reference, nullRate: columnSpec.NullRate, rng: stream,
			})
			continue
		}
		value, err := valueGenerator(columnSpec, column, stream)
		if err != nil {
			return fmt.Errorf("column %s: %w", columnSpec.Column, err)
		}
		for row := range t.rows {
			if columnSpec.NullRate > 0 && stream.Float64() < columnSpec.NullRate {
				continue
			}
			t.rows[row][index] = sql.NullString{String: value(row), Valid: true}
		}
	}
	return nil
}

// valueGenerator returns the function that writes row i of a column.
func valueGenerator(spec columnSpec, column Column, stream *rand.Rand) (func(int) string, error) {
	switch {
	case spec.Sequence != nil:
		start, step := int64(1), int64(1)
		if spec.Sequence.Start != nil {
			start = *spec.Sequence.Start
		}
		if spec.Sequence.Step != nil {
			step = *spec.Sequence.Step
		}
		return func(i int) string { return spec.Sequence.Prefix + strconv.FormatInt(start+int64(i)*step, 10) }, nil
	case spec.Uniform != nil:
		low, high, err := uniformBounds(spec.Uniform, column.Kind)
		if err != nil {
			return nil, err
		}
		return func(int) string { return uniformValue(stream, low, high, column.Kind) }, nil
	case spec.Normal != nil:
		return func(int) string {
			value := spec.Normal.Mean + spec.Normal.Stddev*stream.NormFloat64()
			if column.Kind == KindInteger {
				return strconv.FormatInt(int64(math.Round(value)), 10)
			}
			return strconv.FormatFloat(value, 'g', -1, 64)
		}, nil
	case spec.Choice != nil:
		return func(int) string { return spec.Choice.pick(stream) }, nil
	case spec.Text != nil:
		const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
		return func(int) string {
			text := make([]byte, spec.Text.Length)
			for i := range text {
				text[i] = alphabet[stream.IntN(len(alphabet))]
			}
			return string(text)
		}, nil
	default:
		return func(int) string { return uuidValue(stream) }, nil
	}
}

func (c *choiceSpec) pick(stream *rand.Rand) string {
	if c.Weights == nil {
		return c.Values[stream.IntN(len(c.Values))]
	}
	total := 0.0
	for _, weight := range c.Weights {
		total += weight
	}
	target := stream.Float64() * total
	for i, weight := range c.Weights {
		if target < weight {
			return c.Values[i]
		}
		target -= weight
	}
	return c.Values[len(c.Values)-1]
}

// uuidValue is a version 4 UUID drawn from the column's stream.
func uuidValue(stream *rand.Rand) string {
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[:8], stream.Uint64())
	binary.BigEndian.PutUint64(raw[8:], stream.Uint64())
	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:])
}

// The layouts a uniform date or timestamp range accepts and writes.
const (
	dateLayout      = time.DateOnly
	timestampLayout = "2006-01-02T15:04:05Z"
)

// uniformBounds parses a uniform range for a column kind into two numbers: the
// bounds themselves, days for a date, seconds for a timestamp.
func uniformBounds(spec *uniformSpec, kind Kind) (low, high float64, err error) {
	parse := func(text string) (float64, error) {
		switch kind {
		case KindInteger:
			value, err := strconv.ParseInt(text, 10, 64)
			return float64(value), err
		case KindDate:
			value, err := time.Parse(dateLayout, text)
			return float64(value.Unix() / 86400), err
		case KindTimestamp:
			value, err := time.Parse(time.RFC3339, text)
			if err != nil {
				value, err = time.Parse(dateLayout, text)
			}
			return float64(value.Unix()), err
		default:
			return strconv.ParseFloat(text, 64)
		}
	}
	low, lowErr := parse(spec.Min)
	high, highErr := parse(spec.Max)
	switch {
	case lowErr != nil || highErr != nil:
		return 0, 0, refusef("uniform.min and uniform.max must both be %s values", kind)
	case low > high:
		return 0, 0, refusef("uniform.min is above uniform.max")
	}
	return low, high, nil
}

func uniformValue(stream *rand.Rand, low, high float64, kind Kind) string {
	switch kind {
	case KindInteger:
		return strconv.FormatInt(int64(low)+stream.Int64N(int64(high-low)+1), 10)
	case KindDate:
		day := int64(low) + stream.Int64N(int64(high-low)+1)
		return time.Unix(day*86400, 0).UTC().Format(dateLayout)
	case KindTimestamp:
		second := int64(low) + stream.Int64N(int64(high-low)+1)
		return time.Unix(second, 0).UTC().Format(timestampLayout)
	default:
		return strconv.FormatFloat(low+stream.Float64()*(high-low), 'g', -1, 64)
	}
}
