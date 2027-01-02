package dataset

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"hash"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"ptah.run/internal/datamask"
)

// selectRows keeps the rows of a CSV table whose parents were kept, samples
// them repeatably, and masks them. It compares key values the way the
// database compares them, so two spellings of one value, such as 1 and 01 in
// an integer column, are one key.
func (t *plannedTable) selectRows(ctx context.Context, s session, seed int64, byName map[string]*plannedTable) error {
	source := t.source
	t.columns = source.header
	t.record = TableRecord{
		Table: t.shape.Name, Source: "csv", File: source.spec.CSV, FileSHA256: source.sha256,
		SkippedColumns: source.skipped,
		RowsRead:       len(source.rows), Sample: source.spec.Sample.rule(), Masks: maskRecords(source.masks),
	}
	if err := t.checkUnique(ctx, s); err != nil {
		return err
	}
	candidates, err := t.withParents(ctx, s, byName)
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
	ranker := newRanker(seed, t.shape.Name)
	occurrences := make(map[string]int)
	for _, index := range candidates {
		key := encodeKey(source.rows[index], keyIndexes)
		if keyIndexes == nil {
			// Identical rows are told apart by how many came before, which
			// no file order changes.
			occurrences[string(key)]++
			key = binary.AppendVarint(key, int64(occurrences[string(key)]))
		}
		rankedRows = append(rankedRows, ranked{index: index, key: key, rank: ranker.rank(key)})
	}
	slices.SortFunc(rankedRows, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), bytes.Compare(a.key, b.key))
	})
	keep := len(rankedRows)
	switch sample := source.spec.Sample; {
	case sample == nil:
	case sample.Rows != nil:
		keep = min(keep, *sample.Rows)
	case *sample.Fraction < 1:
		// A rank is below the limit with the probability the fraction
		// names. A fraction of 1 keeps every row: its limit, 2^64, rounds a
		// rank near it up to itself.
		limit := *sample.Fraction * math.Exp2(64)
		keep = slices.IndexFunc(rankedRows, func(row ranked) bool { return float64(row.rank) >= limit })
		if keep < 0 {
			keep = len(rankedRows)
		}
	}
	selected := rankedRows[:keep]
	// Written in key order, so the same rows are written in the same order
	// whatever order the file holds them in.
	slices.SortFunc(selected, func(a, b ranked) int { return bytes.Compare(a.key, b.key) })
	t.raw = make([]row, 0, len(selected))
	t.lines = make([]int, 0, len(selected))
	for _, row := range selected {
		t.raw = append(t.raw, source.rows[row.index])
		t.lines = append(t.lines, source.line[row.index])
	}
	return t.mask()
}

// mask applies the table's masks to the selected rows and checks that every
// masked value fits its column. The keys need no second check: a key column
// takes only HASH, which gives distinct values distinct digests. A value of a
// fixed-length character column is masked without its trailing spaces, which
// the column ignores when it compares, so two spellings of one key mask alike.
func (t *plannedTable) mask() error {
	if len(t.source.masks) == 0 {
		t.rows = t.raw
		return nil
	}
	masks := make([]*datamask.Mask, len(t.columns))
	columns := make([]Column, len(t.columns))
	for index, name := range t.columns {
		masks[index] = t.maskOf(name)
		columns[index], _ = t.column(name)
	}
	t.rows = make([]row, 0, len(t.raw))
	for i, raw := range t.raw {
		values := raw.values()
		for index, mask := range masks {
			if mask == nil || !values[index].Valid {
				continue
			}
			column := columns[index]
			value := values[index].String
			if column.BlankPadded {
				value = strings.TrimRight(value, " ")
			}
			values[index].String = mask.Apply(value)
			if column.MaxLength > 0 && utf8.RuneCountInString(values[index].String) > column.MaxLength {
				return refusef("line %d: the %s mask makes column %s longer than its %d characters",
					t.lines[i], mask.Method, column.Name, column.MaxLength)
			}
		}
		t.rows = append(t.rows, packRow(values))
	}
	return nil
}

// checkUnique refuses two rows that share a value of a key whose columns the
// file holds, as the database compares them. A key with a NULL in it does not
// collide, as in SQL.
func (t *plannedTable) checkUnique(ctx context.Context, s session) error {
	for _, key := range t.shape.Keys {
		if key.Conditional {
			continue
		}
		indexes := t.headerIndexes(key.Columns)
		if indexes == nil {
			continue
		}
		tuples, owners := keyTuples(t.source.rows, indexes)
		classes, err := s.classes(ctx, t.keyColumnsOf(key), tuples)
		if index, cause := located(err, len(owners)); cause != nil {
			return fmt.Errorf("%s line %d: key %s: %w", t.source.spec.CSV, t.source.line[owners[index]], key.Name, cause)
		}
		if err != nil {
			return fmt.Errorf("compare the values of key %s: %w", key.Name, err)
		}
		first := make(map[int64]int, len(classes))
		for i, class := range classes {
			if earlier, taken := first[class]; taken {
				return refusef("%s lines %d and %d have the same value of key %s",
					t.source.spec.CSV, t.source.line[owners[earlier]], t.source.line[owners[i]], key.Name)
			}
			first[class] = i
		}
	}
	return nil
}

// keyColumnsOf returns the shapes of a key's columns, each under the
// collation the index compares it with.
func (t *plannedTable) keyColumnsOf(key Key) []Column {
	columns := t.columnsNamed(key.Columns)
	for i := range columns {
		if i < len(key.Collations) && key.Collations[i] != "" {
			columns[i].Collation = key.Collations[i]
		}
	}
	return columns
}

// keyTuples returns the values at indexes of every row with no NULL among
// them, and the index of the row each tuple came from.
func keyTuples(rows []row, indexes []int) (tuples [][]string, owners []int) {
	for i, packed := range rows {
		tuple := make([]string, len(indexes))
		complete := true
		for j, index := range indexes {
			value := packed.value(index)
			tuple[j], complete = value.String, complete && value.Valid
		}
		if complete {
			tuples = append(tuples, tuple)
			owners = append(owners, i)
		}
	}
	return tuples, owners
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
// other dataset tables are NULL or name a kept parent row. A child value
// matches a parent value the database holds equal to it, compared under the
// parent column's type and collation.
func (t *plannedTable) withParents(ctx context.Context, s session, byName map[string]*plannedTable) ([]int, error) {
	orphan := make([]bool, len(t.source.rows))
	for _, foreign := range t.shape.ForeignKeys {
		parent, inDataset := byName[foreign.Parent]
		if !inDataset || parent == t {
			continue
		}
		indexes := t.headerIndexes(foreign.Columns)
		if indexes == nil {
			continue
		}
		parentTuples, parentOwners := keyTuples(parent.raw, parent.headerIndexes(foreign.ParentColumns))
		childTuples, owners := keyTuples(t.source.rows, indexes)
		if len(childTuples) == 0 {
			continue
		}
		classes, err := s.classes(ctx, parent.columnsNamed(foreign.ParentColumns), append(parentTuples, childTuples...))
		if index, cause := located(err, len(parentTuples)+len(childTuples)); cause != nil {
			if index < len(parentTuples) {
				return nil, fmt.Errorf("%s line %d: foreign key %s: %w", parent.source.spec.CSV,
					parent.lines[parentOwners[index]], foreign.Name, cause)
			}
			return nil, fmt.Errorf("%s line %d: foreign key %s: %w", t.source.spec.CSV,
				t.source.line[owners[index-len(parentTuples)]], foreign.Name, cause)
		}
		if err != nil {
			return nil, fmt.Errorf("match foreign key %s: %w", foreign.Name, err)
		}
		kept := make(map[int64]bool, len(parentTuples))
		for _, class := range classes[:len(parentTuples)] {
			kept[class] = true
		}
		for i, class := range classes[len(parentTuples):] {
			if !kept[class] {
				orphan[owners[i]] = true
			}
		}
	}
	candidates := make([]int, 0, len(t.source.rows))
	for index := range t.source.rows {
		if !orphan[index] {
			candidates = append(candidates, index)
		}
	}
	return candidates, nil
}

// encodeKey encodes the values of a row at indexes, or every value when
// indexes is nil, so two tuples encode alike only when every value matches.
func encodeKey(packed row, indexes []int) []byte {
	var key []byte
	add := func(value sql.NullString) {
		if !value.Valid {
			key = append(key, 0)
			return
		}
		key = append(key, 1)
		key = binary.AppendUvarint(key, uint64(len(value.String)))
		key = append(key, value.String...)
	}
	if indexes == nil {
		for rest := string(packed); rest != ""; {
			var value sql.NullString
			value, rest = nextValue(rest)
			add(value)
		}
		return key
	}
	for _, index := range indexes {
		add(packed.value(index))
	}
	return key
}

// ranker gives a row its place in the selection: a digest of the table and
// the row key, keyed by the seed, so the seed decides the order and the file
// does not. One ranker serves a table, so a row costs no new digest state.
type ranker struct {
	mac   hash.Hash
	table string
	sum   []byte
}

func newRanker(seed int64, table string) *ranker {
	return &ranker{mac: hmac.New(sha256.New, binary.AppendVarint(nil, seed)), table: table}
}

func (r *ranker) rank(key []byte) uint64 {
	r.mac.Reset()
	r.mac.Write([]byte(r.table))
	r.mac.Write([]byte{0})
	r.mac.Write(key)
	r.sum = r.mac.Sum(r.sum[:0])
	return binary.BigEndian.Uint64(r.sum)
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
