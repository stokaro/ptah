package generator

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/pgname"
	"ptah.run/internal/sqlident"
)

// sequenceDraw is a column of a carried table that takes its values from a
// sequence: one it owns, as a serial or identity column does, or one its
// default names.
type sequenceDraw struct {
	tableSchema, table, column string
	// owned is the column's counter where the column owns the sequence.
	owned *sequenceCounter
	// sequenceSchema and sequence name the sequence as the shadow read does:
	// the schema is empty for one in the schema the read leaves unnamed.
	sequenceSchema, sequence string
}

// sharedSequenceSeeds plans the statements that move the sequences that more
// than one carried column draws from, or that a carried column draws from by
// its default without owning it, past the values of every such column
// (descriptor.ManagedData.SharedSequenceSeed). They run after every table's
// rows, so where a column owns such a sequence, they come after the statement
// that table's rows end with and leave the sequence past every column's
// values rather than its own.
//
// One statement per column cannot do it: measured on PostgreSQL 18.7, two
// tables whose id defaults to nextval('shared_seq'), carried with rows 1, 2
// and 1, 2, 3, gave a fresh database a sequence that started at 1, and the
// next row inserted into the first failed on its primary key, (id)=(1). A
// statement per table would leave the sequence at the last table's largest
// value, below the other's.
func sharedSequenceSeeds(
	dialect string,
	shadow *catalog.Database,
	defaultSchema string,
	tables []bootstrapTable,
) (string, error) {
	described, _ := platform.Lookup(dialect)
	template := described.ManagedData.SharedSequenceSeed
	if template == "" || shadow == nil {
		return "", nil
	}
	groups := make(map[string][]sequenceDraw)
	for _, carried := range tables {
		draws, err := sequenceDraws(shadow, defaultSchema, carried)
		if err != nil {
			return "", err
		}
		for _, draw := range draws {
			key := sequenceKey(draw.sequenceSchema, draw.sequence)
			groups[key] = append(groups[key], draw)
		}
	}
	keys := make([]string, 0, len(groups))
	for key, draws := range groups {
		if len(draws) == 1 && draws[0].owned != nil {
			continue
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var seeds strings.Builder
	for _, key := range keys {
		draws := groups[key]
		counter, err := sharedCounter(shadow, key, draws)
		if err != nil {
			return "", err
		}
		seeds.WriteString(renderSharedSeed(dialect, template, draws, counter))
	}
	return seeds.String(), nil
}

// sequenceDraws returns the columns of carried that draw from a sequence,
// two columns of one table drawing from the same sequence included.
//
// The sequence a default draws from is the one the shadow read resolved
// ([catalog.Column.DefaultSequence]), never the name the default's text
// spells: that text is written for the reading session's search_path, so a
// table in schema app whose default draws from public.pub_seq reads
// nextval('pub_seq'::regclass). A default the read did not resolve is
// refused, since the checkpoint cannot tell which sequence to move.
func sequenceDraws(shadow *catalog.Database, defaultSchema string, carried bootstrapTable) ([]sequenceDraw, error) {
	table := shadowTable(shadow, defaultSchema, carried.schema, carried.table)
	if table == nil {
		return nil, nil
	}
	counters := make(map[string]*sequenceCounter, len(carried.shape.counters))
	for i := range carried.shape.counters {
		counters[carried.shape.counters[i].column] = &carried.shape.counters[i]
	}
	var draws []sequenceDraw
	for _, column := range table.Columns {
		if !slices.Contains(carried.shape.columns, column.Name) {
			continue
		}
		draw := sequenceDraw{tableSchema: carried.schema, table: carried.table, column: column.Name}
		switch {
		case column.OwnedSequence != "" && counters[column.Name] != nil:
			draw.owned = counters[column.Name]
			draw.sequenceSchema, draw.sequence = table.Schema, column.OwnedSequence
		case column.ColumnDefault != nil && drawsFromNextval(*column.ColumnDefault):
			if column.DefaultSequence == "" {
				return nil, fmt.Errorf("checkpoint generation failed: the default of column %s.%s, %s, draws from a "+
					"sequence the shadow database's catalog does not name, so the checkpoint cannot tell which "+
					"sequence to move past its values", carried.table, column.Name, *column.ColumnDefault)
			}
			draw.sequenceSchema, draw.sequence = column.DefaultSequenceSchema, column.DefaultSequence
		default:
			continue
		}
		draws = append(draws, draw)
	}
	return draws, nil
}

// drawsFromNextval reports whether columnDefault is nothing but a nextval
// call ([pgname.NextvalSequence]). Which sequence the call reaches, the read
// says; see [sequenceDraws].
func drawsFromNextval(columnDefault string) bool {
	_, ok := pgname.NextvalSequence(columnDefault)
	return ok
}

// shadowTable is the table of shadow that the checkpoint names as schema and
// table, or nil where shadow holds none. The read records no schema for a
// table of defaultSchema, so schema matches it when it names defaultSchema.
func shadowTable(shadow *catalog.Database, defaultSchema, schema, table string) *catalog.Table {
	for i := range shadow.Tables {
		candidate := &shadow.Tables[i]
		if candidate.Name == table && (schema == "" || sameSchema(candidate.Schema, schema, defaultSchema)) {
			return candidate
		}
	}
	return nil
}

// sequenceKey is the identity of the sequence named name in schema, as the
// shadow read names both.
func sequenceKey(schema, name string) string {
	return catalog.QualifyTableName(schema, name)
}

// sharedCounter is where the sequence key names starts and the direction it
// counts in: the counter of the column that owns it where one of draws
// does, the sequence itself where the read describes it on its own, and
// otherwise the column of another table that owns it.
func sharedCounter(shadow *catalog.Database, key string, draws []sequenceDraw) (sequenceCounter, error) {
	for _, draw := range draws {
		if draw.owned != nil {
			return *draw.owned, nil
		}
	}
	for _, sequence := range shadow.Sequences {
		if sequenceKey(sequence.Schema, sequence.Name) != key {
			continue
		}
		counter := sequenceCounter{start: 1}
		if sequence.Start != nil {
			counter.start = *sequence.Start
		}
		counter.descending = sequence.Increment != nil && *sequence.Increment < 0
		return counter, nil
	}
	for _, table := range shadow.Tables {
		for _, column := range table.Columns {
			if column.OwnedSequence == "" || sequenceKey(table.Schema, column.OwnedSequence) != key {
				continue
			}
			counter := sequenceCounter{start: 1, descending: strings.HasPrefix(strings.TrimSpace(column.IdentityIncrement), "-")}
			if written := strings.TrimSpace(column.IdentityStart); written != "" {
				start, err := strconv.ParseInt(written, 10, 64)
				if err != nil {
					return sequenceCounter{}, fmt.Errorf("checkpoint generation failed: the sequence of column %s.%s "+
						"starts at %q, which is not an integer", table.Name, column.Name, written)
				}
				counter.start = start
			}
			return counter, nil
		}
	}
	return sequenceCounter{}, fmt.Errorf("checkpoint generation failed: column %s.%s draws from sequence %s, which "+
		"the shadow database does not describe, so the checkpoint cannot tell where the sequence starts; "+
		"name the sequence's schema in the schemas the checkpoint reads",
		draws[0].table, draws[0].column, key)
}

// renderSharedSeed writes template for the sequence draws take values from,
// which starts and counts as counter does.
func renderSharedSeed(dialect, template string, draws []sequenceDraw, counter sequenceCounter) string {
	slices.SortFunc(draws, func(a, b sequenceDraw) int {
		return strings.Compare(a.tableSchema+"."+a.table+"."+a.column, b.tableSchema+"."+b.table+"."+b.column)
	})
	values := make([]string, 0, len(draws))
	for _, draw := range draws {
		values = append(values, "SELECT "+sqlident.Ident(dialect, draw.column)+" FROM "+
			sqlident.QualifiedIdent(dialect, draw.tableSchema, draw.table))
	}
	sequence := sqlident.QualifiedIdent(dialect, draws[0].sequenceSchema, draws[0].sequence)
	aggregate, comparison := counter.direction()
	return strings.NewReplacer(
		descriptor.SeedSequenceText, strings.ReplaceAll(sequence, "'", "''"),
		descriptor.SeedValues, strings.Join(values, " UNION ALL "),
		descriptor.SeedAggregate, aggregate,
		descriptor.SeedComparison, comparison,
		descriptor.SeedStart, strconv.FormatInt(counter.start, 10),
	).Replace(template) + ";\n"
}
