package compare

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/tableref"
)

// Sequences compares standalone sequence definitions between the target schema
// (Go annotations) and the current database schema.
//
// Only sequences the database reader classifies as standalone reach
// database.Sequences: implicit sequences that back SERIAL / identity columns are
// excluded by the reader, so declaring a plain SERIAL column never produces a
// spurious sequence diff here.
//
// Modification detection is intentionally asymmetric: only options the target
// explicitly sets are compared. A numeric option left unset in the annotation
// (nil pointer) is treated as "unmanaged" and never flagged, so a sequence that
// relies on PostgreSQL defaults does not churn against the catalog's fully
// populated values.
func Sequences(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	cov Coverage,
) {
	sequencesWithSemantics(desired, database, diff, cov, descriptor.Comparison{}, identifier.ForDialect(""))
}

// SequencesWithSemantics compares sequence identity using the target
// database's resolved default schema and identifier rules, and each
// sequence's options as dialect reads them.
func SequencesWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	cov Coverage,
	dialect string,
	semantics identifier.Semantics,
) {
	SequencesWithRules(desired, database, diff, cov, dialect, semantics, schemacomparison.Rules{})
}

// SequencesWithRules compares sequence options under the target's static
// dialect facts and the comparison rules registered by an external provider.
func SequencesWithRules(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	cov Coverage,
	dialect string,
	semantics identifier.Semantics,
	rules schemacomparison.Rules,
) {
	facts := comparisonOf(dialect)
	facts.SequenceStartIsNextValue = facts.SequenceStartIsNextValue || rules.SequenceStartIsNextValue
	sequencesWithSemantics(desired, database, diff, cov, facts, semantics.Normalize(""))
}

func sequencesWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	cov Coverage,
	facts descriptor.Comparison,
	semantics identifier.Semantics,
) {
	generatedSequences := make(map[objectIdentity]schemamodel.Sequence, len(desired.Sequences))
	generatedNames := make(map[objectIdentity]string, len(desired.Sequences))
	for _, sequence := range desired.Sequences {
		identity := newObjectIdentity(objectidentity.KindSequence, sequence.Schema, sequence.Name, semantics)
		generatedSequences[identity] = sequence
		generatedNames[identity] = sequence.QualifiedName()
	}

	databaseSequences := make(map[objectIdentity]catalog.Sequence, len(database.Sequences))
	databaseNames := make(map[objectIdentity]string, len(database.Sequences))
	for _, sequence := range database.Sequences {
		identity := newObjectIdentity(objectidentity.KindSequence, sequence.Schema, sequence.Name, semantics)
		databaseSequences[identity] = sequence
		databaseNames[identity] = sequence.QualifiedName()
	}

	for identity, generatedSequence := range generatedSequences {
		databaseSequence, exists := databaseSequences[identity]
		if !exists {
			diff.SequencesAdded = append(diff.SequencesAdded, generatedSequence)
			continue
		}
		diff.Matched.Sequences++
		if generatedSequence.OwnedBy == "" && sequenceOwnerLeaving(databaseSequence, diff, semantics) {
			// The sequence survives even when the owner it did not manage
			// is removed. PostgreSQL would otherwise drop the sequence too.
			generatedSequence.OwnedBy = "NONE"
		}
		if changes := sequenceChanges(generatedSequence, databaseSequence, facts); len(changes) > 0 {
			// A declaration cannot name the cache's scope, so the change keeps
			// the scope the database holds. On CockroachDB a cache set with
			// CACHE n changes the cache each node keeps, and while the sequence
			// keeps one per session that cache is the one in effect: v26.4.1
			// still reads the old size after the ALTER, and every comparison
			// plans it again.
			generatedSequence.CachePerSession = databaseSequence.CachePerSession
			diff.SequencesModified = append(diff.SequencesModified, difftypes.SequenceDiff{
				SequenceName: generatedNames[identity],
				Changes:      changes,
				Desired:      generatedSequence,
			})
		}
	}

	for identity, databaseSequence := range databaseSequences {
		if _, exists := generatedSequences[identity]; !exists {
			diff.SequencesRemoved = append(diff.SequencesRemoved, sequenceFromCatalog(databaseSequence))
		}
	}

	// The Atlas-compatible surface omits `sequence` blocks the binary it stands
	// in for refuses; a document that left one out has said nothing about it,
	// and nothing is not a drop (stokaro/ptah#1276).
	//
	// A declared sequence carrying `if_not_exists` is planned even against a
	// read that never looked, because `CREATE SEQUENCE IF NOT EXISTS` is right
	// either way. One without it is withheld and named, since `CREATE SEQUENCE`
	// against an existing sequence fails the migration.
	sequenceGuards := make(map[string]bool, len(generatedSequences))
	for identity, sequence := range generatedSequences {
		sequenceGuards[generatedNames[identity]] = sequence.IfNotExists
	}
	kept, withheld := keepPlannedAdditions(cov,
		coverage.Sequence, diff.SequencesAdded, sequenceSpelling, sequenceDisplay, guardedCreations(sequenceGuards),
	)
	diff.SequencesAdded = kept
	cov.recordUndecidedAdditions(withheld)
	diff.SequencesRemoved = keepPlannedRemovals(cov, coverage.Sequence, diff.SequencesRemoved, sequenceSpelling)

	sortSequences(diff.SequencesAdded)
	sortSequences(diff.SequencesRemoved)
	sort.Slice(diff.SequencesModified, func(i, j int) bool {
		return diff.SequencesModified[i].SequenceName < diff.SequencesModified[j].SequenceName
	})
}

// sequenceOwnerLeaving reports an owner the same plan drops, without relying
// on the sequence owner's catalog spelling matching the diff's spelling.
func sequenceOwnerLeaving(sequence catalog.Sequence, diff *difftypes.SchemaDiff, semantics identifier.Semantics) bool {
	owner, ok := tableref.ParseColumn(sequence.OwnedBy)
	if !ok {
		return false
	}
	ownerTable := newTableIdentity(cmp.Or(owner.Schema, sequence.Schema), owner.Table, semantics)
	for _, table := range diff.TablesRemoved {
		if newQualifiedTableIdentity(table.Name, semantics) == ownerTable {
			return true
		}
	}
	for _, table := range diff.TablesModified {
		if newQualifiedTableIdentity(table.TableName, semantics) == ownerTable {
			return slices.ContainsFunc(table.ColumnsRemoved, func(column schemamodel.Field) bool {
				return semantics.ColumnIdentityKey(column.Name) == semantics.ColumnIdentityKey(owner.Column)
			})
		}
	}
	return false
}

// nextvalDefault is a column default that draws from one sequence, as a catalog
// prints it.
var nextvalDefault = regexp.MustCompile(`(?i)^nextval\('([^']+)'(?:::regclass)?\)$`)

// OwnedDefaultSequences marks each column change of diff that moves a default off
// a sequence its column owns, where the plan keeps that sequence; see
// [difftypes.ColumnDiff.OwnedDefaultSequence]. It runs after the sequences are
// compared, since a removed sequence is not kept.
func OwnedDefaultSequences(database *catalog.Database, diff *difftypes.SchemaDiff, semantics identifier.Semantics) {
	if database == nil || len(database.Sequences) == 0 {
		return
	}
	for i := range diff.TablesModified {
		tableDiff := &diff.TablesModified[i]
		table := objectlookup.Qualified(database.Tables, tableDiff.TableName, semantics)
		if table == nil {
			continue
		}
		for j := range tableDiff.ColumnsModified {
			columnDiff := &tableDiff.ColumnsModified[j]
			columnDiff.OwnedDefaultSequence = ownedDefaultSequence(database, diff, *table, *columnDiff, semantics)
		}
	}
}

// ownedDefaultSequence is the sequence [OwnedDefaultSequences] marks on change, a
// change of a column of table, or "".
func ownedDefaultSequence(
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	table catalog.Table,
	change difftypes.ColumnDiff,
	semantics identifier.Semantics,
) string {
	_, plain := change.Changes["default"]
	_, expression := change.Changes["default_expr"]
	if !plain && !expression {
		return ""
	}
	for _, column := range table.Columns {
		if column.ColumnDefault == nil || semantics.ColumnIdentityKey(column.Name) != semantics.ColumnIdentityKey(change.ColumnName) {
			continue
		}
		drawn := nextvalDefault.FindStringSubmatch(strings.TrimSpace(*column.ColumnDefault))
		if drawn == nil {
			return ""
		}
		sequence := objectlookup.Qualified(database.Sequences, drawn[1], semantics)
		if sequence == nil || !sequenceOwnedBy(*sequence, table, column.Name, semantics) ||
			objectlookup.Qualified([]schemamodel.Sequence(diff.SequencesRemoved), sequence.QualifiedName(), semantics) != nil {
			return ""
		}
		return sequence.QualifiedName()
	}
	return ""
}

// sequenceOwnedBy reports whether column of table owns sequence. A reader qualifies
// the owner with its schema only when it differs from the sequence's own, and
// writes it as [tableref.Column] does, so it is split by its quotes: a name may
// hold a dot.
func sequenceOwnedBy(sequence catalog.Sequence, table catalog.Table, column string, semantics identifier.Semantics) bool {
	owner, ok := tableref.ParseColumn(sequence.OwnedBy)
	if !ok || semantics.ColumnIdentityKey(owner.Column) != semantics.ColumnIdentityKey(column) {
		return false
	}
	schema := cmp.Or(owner.Schema, sequence.Schema)
	return semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(schema, owner.Table)) ==
		semantics.QualifiedTableIdentityKey(table.QualifiedName())
}

// ColumnSequencesLeaving settles the sequences a column owns as part of itself, which
// the reader does not report as sequences of their own. It runs after the sequences are
// compared.
//
// A declaration that names such a sequence does not add it, as CREATE SEQUENCE would
// answer that the relation exists. A sequence nothing declares joins the removed ones
// where the comparison takes the column's default away: a serial column the declaration
// writes as a plain type. With its default gone the reader reports such a sequence as
// one of its own, so a plan that left it would drop it on the next run.
//
// A sequence is matched as the sequence comparison matches one, with a schema left
// out read as the default schema: a dump writes `public.t_id_seq`, and the reader
// reports a table of the default schema with no schema. The removed sequence names
// its column as [tableref.Column] writes an owner, so the identity that takes the
// column over finds it when a name holds a dot. Where dialect compares the type of
// such a sequence, it carries that type, so a rollback builds the sequence it takes
// away rather than a bigint one.
//
// A sequence an exclude selector names stays, and the column only stops drawing from it.
func ColumnSequencesLeaving(database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) {
	if database == nil {
		return
	}
	sequenceType := func(column catalog.Column) string {
		if !comparisonOf(dialect).SerialSequenceType {
			return ""
		}
		return cmp.Or(column.OwnedSequenceType, integerSequenceType(column.DataType))
	}
	declared := func(schema, name string) bool {
		owned := newObjectIdentity(objectidentity.KindSequence, schema, name, semantics)
		return slices.ContainsFunc(diff.SequencesAdded, func(sequence schemamodel.Sequence) bool {
			return newObjectIdentity(objectidentity.KindSequence, sequence.Schema, sequence.Name, semantics) == owned
		})
	}
	for _, tableDiff := range diff.TablesModified {
		table := objectlookup.Qualified(database.Tables, tableDiff.TableName, semantics)
		if table == nil {
			continue
		}
		for _, columnDiff := range tableDiff.ColumnsModified {
			for _, column := range table.Columns {
				if semantics.ColumnIdentityKey(column.Name) == semantics.ColumnIdentityKey(columnDiff.ColumnName) &&
					column.OwnedSequence != "" && !column.OwnedSequenceExcluded && column.IsAutoIncrement &&
					defaultLeaves(columnDiff) && !declared(table.Schema, column.OwnedSequence) {
					diff.SequencesRemoved = append(diff.SequencesRemoved, schemamodel.Sequence{
						Name: column.OwnedSequence, Schema: table.Schema, OwnedBy: tableref.Column("", table.Name, column.Name),
						AsType: sequenceType(column),
					})
				}
			}
		}
	}
	diff.SequencesAdded = slices.DeleteFunc(diff.SequencesAdded, func(sequence schemamodel.Sequence) bool {
		added := newObjectIdentity(objectidentity.KindSequence, sequence.Schema, sequence.Name, semantics)
		return slices.ContainsFunc(database.Tables, func(table catalog.Table) bool {
			return slices.ContainsFunc(table.Columns, func(column catalog.Column) bool {
				return column.OwnedSequence != "" &&
					newObjectIdentity(objectidentity.KindSequence, table.Schema, column.OwnedSequence, semantics) == added
			})
		})
	})
}

// ColumnSequencesArriving adds to the sequences the plan creates the one each plain
// column takes where the comparison makes it serial; see
// [difftypes.ColumnDiff.SerialSequence]. A sequence of that name the declaration leaves
// out stays and becomes the column's, as dropping it and building it again would
// answer that the name exists. It runs after the sequences are compared. The owner is
// written as [tableref.Column] writes one, so a column name holding a dot renders as
// one name in OWNED BY.
func ColumnSequencesArriving(database *catalog.Database, diff *difftypes.SchemaDiff, semantics identifier.Semantics) {
	if database == nil {
		return
	}
	for _, tableDiff := range diff.TablesModified {
		table := objectlookup.Qualified(database.Tables, tableDiff.TableName, semantics)
		if table == nil {
			continue
		}
		for _, columnDiff := range tableDiff.ColumnsModified {
			if columnDiff.SerialSequence == "" {
				continue
			}
			owner := tableref.Column(table.Schema, table.Name, columnDiff.ColumnName)
			sequence := schemamodel.Sequence{Name: columnDiff.SerialSequence, Schema: table.Schema, OwnedBy: owner, AsType: serialSequenceType(columnDiff.Desired.Type)}
			position := slices.IndexFunc(diff.SequencesRemoved, func(removed schemamodel.Sequence) bool {
				return semantics.IndexIdentityKey(removed.Name) == semantics.IndexIdentityKey(sequence.Name) &&
					semantics.TableIdentityKey(removed.Schema) == semantics.TableIdentityKey(sequence.Schema)
			})
			if position < 0 {
				diff.SequencesAdded = append(diff.SequencesAdded, sequence)
				continue
			}
			diff.SequencesRemoved = slices.Delete(diff.SequencesRemoved, position, position+1)
			diff.SequencesModified = append(diff.SequencesModified, difftypes.SequenceDiff{
				SequenceName: sequence.QualifiedName(),
				Changes:      map[string]string{"owned_by": difftypes.ChangeText("", owner)},
				Desired:      sequence,
			})
		}
	}
	sortSequences(diff.SequencesAdded)
}

// serialSequenceType is the type of the sequence a column of the serial type declared
// draws from, and bigint, a sequence's own default, for a type that names no integer.
func serialSequenceType(declared string) string {
	return cmp.Or(integerSequenceType(declared), "bigint")
}

// integerSequenceType is the type of the sequence PostgreSQL builds for a column of
// columnType, a serial type or the integer type it stores: smallint, integer or
// bigint, the three types a sequence has. It is empty for any other type.
func integerSequenceType(columnType string) string {
	switch canonical := pgtypename.Format(columnType); canonical {
	case "smallint", "integer", "bigint":
		return canonical
	case "auto_increment":
		return "integer"
	case "bigint auto_increment":
		return "bigint"
	default:
		return ""
	}
}

// defaultLeaves reports whether change takes the column's default away.
func defaultLeaves(change difftypes.ColumnDiff) bool {
	for _, key := range []string{"default", "default_expr"} {
		if _, after, changed := difftypes.CutChange(change.Changes[key]); changed && after == "" {
			return true
		}
	}
	return false
}

// sequenceChanges records the option-by-option transitions between a declared
// sequence and its introspected counterpart, read as facts states. Unset (nil)
// target options are skipped so that only explicitly declared options are
// managed.
func sequenceChanges(target schemamodel.Sequence, current catalog.Sequence, facts descriptor.Comparison) map[string]string {
	changes := make(map[string]string)

	if target.AsType != "" && !sameSequenceType(target.AsType, current.DataType) {
		changes["as"] = difftypes.ChangeText(current.DataType, target.AsType)
	}
	// Where a start is where the counter stands, or changing it moves the
	// counter, a counter at or past the declared start holds it. Counted as a
	// change, every comparison after the first NEXTVAL plans a START WITH
	// nobody asked for on Oracle, and on SQL Server the plan sends the counter
	// back over values it has issued.
	//
	// A declaration that turns the sequence around starts it anew: the values
	// behind the counter are the ones it issued, and it would issue them again.
	counter, reversed := current.LastValue, reverses(target.Increment, current.Increment)
	if facts.SequenceStartIsNextValue {
		counter, reversed = current.Start, false
	}
	if reversed || !startReached(target, current, counter) {
		compareInt64Option(changes, "start", target.Start, current.Start)
	}
	compareInt64Option(changes, "increment", target.Increment, current.Increment)
	compareInt64Option(changes, "minvalue", target.MinValue, current.MinValue)
	compareInt64Option(changes, "maxvalue", target.MaxValue, current.MaxValue)
	compareInt64Option(changes, "cache", target.Cache, current.Cache)
	if target.Cycle != current.Cycle {
		changes["cycle"] = fmt.Sprintf("%t -> %t", current.Cycle, target.Cycle)
	}
	owner := target.OwnedBy
	if strings.EqualFold(owner, "NONE") && current.OwnedBy == "" {
		owner = ""
	}
	if owner != "" && !strings.EqualFold(owner, current.OwnedBy) {
		changes["owned_by"] = difftypes.ChangeText(current.OwnedBy, target.OwnedBy)
	}

	return changes
}

// sameSequenceType reports whether two names are one integer type: a
// declaration says int, int4 or integer, PostgreSQL's catalog integer and SQL
// Server's int.
func sameSequenceType(declared, held string) bool {
	return strings.EqualFold(declared, held) || canonicalSequenceType(declared) == canonicalSequenceType(held)
}

// canonicalSequenceType is name in the spelling a parsed annotation carries.
func canonicalSequenceType(name string) string {
	sequence := schemamodel.Sequence{AsType: name}
	sequence.Canonicalize()
	return sequence.AsType
}

// reverses reports whether two increments count in opposite directions.
func reverses(declared, held *int64) bool {
	return declared != nil && held != nil && (*declared < 0) != (*held < 0)
}

// startReached reports whether counter, a value current issues, is at or past
// target's declared start, in the direction the sequence counts: at or above
// it for an ascending sequence, at or below it for a descending one. A side
// that states no increment reads as the other side's. A read that says nothing
// of the counter gives none, and no start is then reached.
func startReached(target schemamodel.Sequence, current catalog.Sequence, counter *int64) bool {
	if target.Start == nil || counter == nil {
		return false
	}
	increment := cmp.Or(current.Increment, target.Increment)
	if increment != nil && *increment < 0 {
		return *counter <= *target.Start
	}
	return *counter >= *target.Start
}

// compareInt64Option records a change when the target explicitly sets an option
// whose value differs from the current one. A nil target pointer means the
// option is unmanaged and is skipped.
func compareInt64Option(changes map[string]string, key string, target, current *int64) {
	if target == nil {
		return
	}
	if current == nil {
		changes[key] = fmt.Sprintf("<unset> -> %d", *target)
		return
	}
	if *target != *current {
		changes[key] = fmt.Sprintf("%d -> %d", *current, *target)
	}
}

// sequenceFromCatalog carries a sequence the database reported into the shape
// the diff holds. Every property a read establishes has a home in the model;
// the one rename is DataType, which the model spells AsType because that is the
// word a declaration uses.
func sequenceFromCatalog(reported catalog.Sequence) schemamodel.Sequence {
	return schemamodel.Sequence{
		Name:      reported.Name,
		Schema:    reported.Schema,
		AsType:    reported.DataType,
		Start:     reported.Start,
		Increment: reported.Increment,
		MinValue:  reported.MinValue,
		MaxValue:  reported.MaxValue,
		Cache:     reported.Cache,
		Cycle:     reported.Cycle,
		OwnedBy:   reported.OwnedBy,
		Comment:   reported.Comment,

		CachePerSession: reported.CachePerSession,
	}
}

// sequenceSpelling is qualifiedName for a change that carries its operand.
func sequenceSpelling(sequence schemamodel.Sequence) (schema string, spellings []string) {
	return qualifiedName(sequence.QualifiedName())
}

// sequenceDisplay names one for a record a person reads.
func sequenceDisplay(sequence schemamodel.Sequence) string { return sequence.QualifiedName() }

// sortSequences orders by the key the name lists were sorted on.
func sortSequences(sequences difftypes.SequenceChanges) {
	sort.Slice(sequences, func(i, j int) bool {
		return sequences[i].QualifiedName() < sequences[j].QualifiedName()
	})
}
