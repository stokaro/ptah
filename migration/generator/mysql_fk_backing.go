package generator

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/mysqlindex"
)

type mysqlIndexCandidate struct {
	ref            difftypes.IndexRef
	keyColumns     []string
	positionsKnown bool
	incomplete     bool
	desired        bool
}

type mysqlIndexCoverage uint8

const (
	mysqlIndexDoesNotCover mysqlIndexCoverage = iota
	mysqlIndexCoverageAmbiguous
	mysqlIndexCovers
)

type mysqlForeignKeyState struct {
	ref     difftypes.IndexRef
	columns []string
	added   bool
}

// A backing index serves only foreign keys on its own table. Select
// that state once per node and keep rollback order across all tables.
type mysqlTableKeys struct {
	indexes     []mysqlIndexCandidate
	foreignKeys []mysqlForeignKeyState
}

func (s *mysqlForeignKeyIndexSimulation) keysFor(table string) *mysqlTableKeys {
	key := s.tableIdentity(table)
	if s.tables[key] == nil {
		s.tables[key] = new(mysqlTableKeys)
	}
	return s.tables[key]
}

type mysqlForeignKeyIndexSimulation struct {
	dialect   string
	semantics identifier.Semantics
	tables    map[string]*mysqlTableKeys
	*mysqlTableKeys
	reverseRemovals   []difftypes.IndexRef
	reverseRemovalSet map[difftypes.IndexRef]struct{}
	autoRemovalSet    map[difftypes.IndexRef]struct{}
	createdTables     map[string]struct{}
	addedColumns      map[string]map[string]struct{}
	indexNaming       descriptor.IndexNaming
}

func addMySQLFamilyForeignKeyBackingIndexRemovals(
	reverseDiff,
	upDiff *difftypes.SchemaDiff,
	current *catalog.Database,
	dialect string,
	forwardNodes []ast.Node,
) error {
	// An engine whose server builds a foreign key an index named after the
	// key's first column states it in its descriptor, and the SQL reader and
	// the comparison read the same field.
	described, _ := platform.Lookup(dialect)
	if described.ForeignKeyNaming != descriptor.ForeignKeyNamingTableNumbered {
		return nil
	}

	semantics := upDiff.EffectiveIdentifierSemantics(dialect)
	simulation := mysqlForeignKeyIndexSimulation{
		dialect:           platform.NormalizeDialect(dialect),
		semantics:         semantics,
		tables:            make(map[string]*mysqlTableKeys),
		reverseRemovals:   reverseDiff.IndexRemovals(),
		reverseRemovalSet: mysqlIndexIdentitySet(reverseDiff.IndexRemovals(), semantics),
		autoRemovalSet:    make(map[difftypes.IndexRef]struct{}),
		createdTables:     make(map[string]struct{}),
		addedColumns:      make(map[string]map[string]struct{}),
		indexNaming:       described.IndexNaming,
	}
	for _, candidate := range mysqlCurrentKeyCandidates(current, semantics, described.IndexNaming) {
		group := simulation.keysFor(candidate.ref.TableName)
		group.indexes = append(group.indexes, candidate)
	}
	for _, key := range mysqlCurrentForeignKeys(current) {
		group := simulation.keysFor(key.ref.TableName)
		group.foreignKeys = append(group.foreignKeys, key)
	}
	for _, node := range forwardNodes {
		if err := simulation.applyNode(node); err != nil {
			return err
		}
	}
	reverseDiff.SetIndexRemovals(simulation.reverseRemovals)
	return nil
}

func (s *mysqlForeignKeyIndexSimulation) applyNode(node ast.Node) error {
	switch typed := node.(type) {
	case *ast.CreateTableNode:
		s.mysqlTableKeys = s.keysFor(typed.Name)
		return s.createTable(typed)
	case *ast.IndexNode:
		s.mysqlTableKeys = s.keysFor(typed.Table)
		s.addIndex(mysqlIndexCandidateFromNode(typed, s.indexNaming))
	case *ast.DropIndexNode:
		s.mysqlTableKeys = s.keysFor(typed.Table)
		s.removeIndex(difftypes.IndexRef{Name: typed.Name, TableName: typed.Table})
		return s.validateForeignKeyCoverage()
	case *ast.AlterTableNode:
		s.mysqlTableKeys = s.keysFor(typed.Name)
		removes, err := s.applyAlterTable(typed)
		if err != nil || !removes {
			return err
		}
		return s.validateForeignKeyCoverage()
	case *ast.DropTableNode:
		s.dropTables(typed)
	}
	return nil
}

func (s *mysqlForeignKeyIndexSimulation) createTable(node *ast.CreateTableNode) error {
	*s.mysqlTableKeys = mysqlTableKeys{}
	s.createdTables[s.tableIdentity(node.Name)] = struct{}{}
	for _, column := range node.Columns {
		s.addColumnKeys(node.Name, column)
	}
	for _, index := range node.Indexes {
		s.addIndex(mysqlIndexCandidateFromNode(index, s.indexNaming))
	}
	for _, constraint := range node.Constraints {
		if constraint != nil && constraint.Type != ast.ForeignKeyConstraint {
			if err := s.addConstraint(node.Name, constraint); err != nil {
				return err
			}
		}
	}
	for _, constraint := range node.Constraints {
		if constraint != nil && constraint.Type == ast.ForeignKeyConstraint {
			if err := s.addConstraint(node.Name, constraint); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *mysqlForeignKeyIndexSimulation) addColumnKeys(table string, column *ast.ColumnNode) {
	if column == nil {
		return
	}
	if column.Primary {
		s.addIndex(mysqlColumnIndexCandidate(table, "PRIMARY", column.Name))
	}
	if column.Unique {
		s.addIndex(mysqlColumnIndexCandidate(table, column.Name, column.Name))
	}
}

func (s *mysqlForeignKeyIndexSimulation) dropColumn(table, column string) {
	for position := range s.indexes {
		candidate := &s.indexes[position]
		if s.tableIdentity(candidate.ref.TableName) != s.tableIdentity(table) {
			continue
		}
		candidate.keyColumns = slices.DeleteFunc(candidate.keyColumns, func(keyColumn string) bool {
			return s.sameColumnIdentity(keyColumn, column)
		})
	}
	s.indexes = slices.DeleteFunc(s.indexes, func(candidate mysqlIndexCandidate) bool {
		return s.tableIdentity(candidate.ref.TableName) == s.tableIdentity(table) && len(candidate.keyColumns) == 0
	})
	if columns := s.addedColumns[s.tableIdentity(table)]; columns != nil {
		delete(columns, s.semantics.ColumnIdentityKey(column))
	}
}

func (s *mysqlForeignKeyIndexSimulation) renameColumn(table, oldName, newName string) {
	for position := range s.indexes {
		candidate := &s.indexes[position]
		if s.tableIdentity(candidate.ref.TableName) != s.tableIdentity(table) {
			continue
		}
		for columnPosition, column := range candidate.keyColumns {
			if s.sameColumnIdentity(column, oldName) {
				candidate.keyColumns[columnPosition] = newName
			}
		}
	}
	for position := range s.foreignKeys {
		foreignKey := &s.foreignKeys[position]
		if s.tableIdentity(foreignKey.ref.TableName) != s.tableIdentity(table) {
			continue
		}
		for columnPosition, column := range foreignKey.columns {
			if s.sameColumnIdentity(column, oldName) {
				foreignKey.columns[columnPosition] = newName
			}
		}
	}
	if columns := s.addedColumns[s.tableIdentity(table)]; columns != nil {
		oldIdentity := s.semantics.ColumnIdentityKey(oldName)
		if _, added := columns[oldIdentity]; added {
			delete(columns, oldIdentity)
			columns[s.semantics.ColumnIdentityKey(newName)] = struct{}{}
		}
	}
}

func (s *mysqlForeignKeyIndexSimulation) renameTable(oldName, newName string) {
	oldIdentity := s.tableIdentity(oldName)
	delete(s.tables, oldIdentity)
	s.tables[s.tableIdentity(newName)] = s.mysqlTableKeys
	for position := range s.indexes {
		if s.tableIdentity(s.indexes[position].ref.TableName) == oldIdentity {
			s.indexes[position].ref.TableName = newName
		}
	}
	for position := range s.foreignKeys {
		if s.tableIdentity(s.foreignKeys[position].ref.TableName) == oldIdentity {
			s.foreignKeys[position].ref.TableName = newName
		}
	}
	if _, created := s.createdTables[oldIdentity]; created {
		delete(s.createdTables, oldIdentity)
		s.createdTables[s.tableIdentity(newName)] = struct{}{}
	}
	if columns := s.addedColumns[oldIdentity]; columns != nil {
		delete(s.addedColumns, oldIdentity)
		s.addedColumns[s.tableIdentity(newName)] = columns
	}
}

func (s *mysqlForeignKeyIndexSimulation) dropTables(node *ast.DropTableNode) {
	tables := node.Names
	if len(tables) == 0 && node.Name != "" {
		tables = []string{node.Name}
	}
	for _, table := range tables {
		delete(s.tables, s.tableIdentity(table))
		delete(s.createdTables, s.tableIdentity(table))
		delete(s.addedColumns, s.tableIdentity(table))
	}
}

// applyAlterTable applies one ALTER TABLE and reports whether it removes an index or a
// column. The server checks the foreign keys against the table the statement leaves, so
// the caller asks for the coverage once the whole statement is in: `DROP INDEX k, MODIFY
// COLUMN a bigint UNIQUE` leaves a key over `a` an index, which the drop alone would not.
func (s *mysqlForeignKeyIndexSimulation) applyAlterTable(node *ast.AlterTableNode) (removes bool, _ error) {
	table := node.Name
	for _, operation := range node.Operations {
		switch typed := operation.(type) {
		case *ast.AddColumnOperation:
			s.markAddedColumn(table, typed.Column)
			s.addColumnKeys(table, typed.Column)
		case *ast.ModifyColumnOperation:
			s.addColumnKeys(table, typed.Column)
		case *ast.DropColumnOperation:
			s.dropColumn(table, typed.ColumnName)
			removes = true
		case *ast.RenameColumnOperation:
			s.renameColumn(table, typed.OldName, typed.NewName)
		case *ast.RenameTableOperation:
			s.renameTable(table, typed.NewName)
			table = typed.NewName
		case *ast.AddConstraintOperation:
			if err := s.addConstraint(table, typed.Constraint); err != nil {
				return false, err
			}
		case *ast.DropConstraintOperation:
			s.dropConstraint(table, typed)
			removes = removes || typed.PrimaryKey || typed.Unique
		case *ast.ReplaceIndexOperation:
			s.replaceIndex(table, typed)
			removes = true
		case *ast.AddIndexOperation:
			s.addIndex(mysqlIndexCandidateFromNode(typed.Index, s.indexNaming))
		}
	}
	return removes, nil
}

// replaceIndex applies `DROP INDEX k, ADD INDEX k (...)`, one statement: the
// server checks the foreign keys against the table the statement leaves, so
// the dropped index needs no cover while the added one takes its place. The
// statement may drop indexes under other names too, and those leave with it.
func (s *mysqlForeignKeyIndexSimulation) replaceIndex(table string, op *ast.ReplaceIndexOperation) {
	index := op.Index
	if index == nil {
		return
	}
	added := *index
	added.Table = table
	ref := difftypes.IndexRef{Name: added.Name, TableName: table}
	s.indexes = slices.DeleteFunc(s.indexes, func(candidate mysqlIndexCandidate) bool {
		return s.sameIndexIdentity(candidate.ref, ref) || slices.ContainsFunc(op.Drops, func(name string) bool {
			return s.sameIndexIdentity(candidate.ref, difftypes.IndexRef{Name: name, TableName: table})
		})
	})
	s.addIndex(mysqlIndexCandidateFromNode(&added, s.indexNaming))
}

func (s *mysqlForeignKeyIndexSimulation) addConstraint(
	table string,
	constraint *ast.ConstraintNode,
) error {
	if constraint == nil {
		return nil
	}
	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		s.addIndex(mysqlConstraintIndexCandidate(table, "PRIMARY", constraint, s.indexNaming))
	case ast.UniqueConstraint:
		s.addIndex(mysqlConstraintIndexCandidate(table, constraint.Name, constraint, s.indexNaming))
	case ast.ForeignKeyConstraint:
		return s.addForeignKey(table, constraint)
	}
	return nil
}

func (s *mysqlForeignKeyIndexSimulation) addForeignKey(
	table string,
	constraint *ast.ConstraintNode,
) error {
	foreignKey := mysqlForeignKeyState{
		ref:     difftypes.IndexRef{Name: constraint.Name, TableName: table},
		columns: slices.Clone(constraint.Columns),
		added:   true,
	}
	coverage, ambiguous := mysqlForeignKeyCoverage(s.indexes, foreignKey, s.semantics)
	switch coverage {
	case mysqlIndexCoverageAmbiguous:
		return ambiguousMySQLForeignKeyIndexError(foreignKey, ambiguous, s.dialect)
	case mysqlIndexDoesNotCover:
		if s.hasSameNamedIndex(foreignKey.ref) {
			return fmt.Errorf(
				"cannot add foreign key %q on table %q for dialect %q: "+
					"existing same-named index does not cover the foreign-key columns, "+
					"so the server cannot create the required backing index",
				foreignKey.ref.Name,
				foreignKey.ref.TableName,
				s.dialect,
			)
		}
		s.addGeneratedBackingIndex(foreignKey)
	case mysqlIndexCovers:
		if replaced := s.builtIndexesOfItsColumnsAlone(foreignKey); len(replaced) > 0 {
			s.indexes = slices.DeleteFunc(s.indexes, func(candidate mysqlIndexCandidate) bool {
				return slices.ContainsFunc(replaced, func(ref difftypes.IndexRef) bool { return s.sameIndexIdentity(candidate.ref, ref) })
			})
			for _, ref := range replaced {
				s.removeAutoReverseRemoval(ref)
			}
			s.addGeneratedBackingIndex(foreignKey)
		}
	}
	s.foreignKeys = append(s.foreignKeys, foreignKey)
	return nil
}

// builtIndexesOfItsColumnsAlone answers the indexes over exactly foreignKey's columns
// that the server built for another key in this plan, where nothing else serves
// foreignKey. The server then builds the new key an index of its own in their place,
// under the new key's name. Measured on MySQL 8.4 and 26.10 and MariaDB 12.3: with c_fk
// over qid, ADD CONSTRAINT d_fk FOREIGN KEY (qid) leaves one index, d_fk, also after
// c_fk is dropped, while an index the author named c_fk stays and d_fk stands on it.
func (s *mysqlForeignKeyIndexSimulation) builtIndexesOfItsColumnsAlone(foreignKey mysqlForeignKeyState) []difftypes.IndexRef {
	var built []difftypes.IndexRef
	for _, candidate := range s.indexes {
		if mysqlCandidateForeignKeyCoverage(candidate, foreignKey, s.semantics) != mysqlIndexDoesNotCover {
			if !candidate.desired || len(candidate.keyColumns) != len(foreignKey.columns) {
				return nil
			}
			built = append(built, candidate.ref)
		}
	}
	return built
}

func (s *mysqlForeignKeyIndexSimulation) hasSameNamedIndex(ref difftypes.IndexRef) bool {
	return slices.ContainsFunc(s.indexes, func(candidate mysqlIndexCandidate) bool {
		return s.sameIndexIdentity(candidate.ref, ref)
	})
}

func (s *mysqlForeignKeyIndexSimulation) addGeneratedBackingIndex(
	foreignKey mysqlForeignKeyState,
) {
	if foreignKey.added &&
		!s.tableWasCreated(foreignKey.ref.TableName) &&
		!s.allForeignKeyColumnsWereAdded(foreignKey) {
		identity := indexscope.IdentityKeyWithSemantics(s.semantics, foreignKey.ref)
		if _, exists := s.reverseRemovalSet[identity]; !exists {
			s.reverseRemovals = append(s.reverseRemovals, foreignKey.ref)
			s.reverseRemovalSet[identity] = struct{}{}
			s.autoRemovalSet[identity] = struct{}{}
		}
	}
	s.addIndex(mysqlIndexCandidate{
		ref:            foreignKey.ref,
		keyColumns:     slices.Clone(foreignKey.columns),
		positionsKnown: true,
		desired:        true,
	})
}

func (s *mysqlForeignKeyIndexSimulation) dropConstraint(
	table string,
	operation *ast.DropConstraintOperation,
) {
	switch {
	case operation.ForeignKey:
		s.foreignKeys = slices.DeleteFunc(s.foreignKeys, func(foreignKey mysqlForeignKeyState) bool {
			return s.sameIndexIdentity(
				foreignKey.ref,
				difftypes.IndexRef{Name: operation.ConstraintName, TableName: table},
			)
		})
	case operation.PrimaryKey:
		s.removeIndex(difftypes.IndexRef{Name: "PRIMARY", TableName: table})
	case operation.Unique:
		s.removeIndex(difftypes.IndexRef{Name: operation.ConstraintName, TableName: table})
	}
}

func (s *mysqlForeignKeyIndexSimulation) addIndex(candidate mysqlIndexCandidate) {
	s.indexes = append(s.indexes, candidate)
	if !candidate.desired {
		s.discardSupersededGeneratedIndexes(candidate)
	}
}

func (s *mysqlForeignKeyIndexSimulation) discardSupersededGeneratedIndexes(candidate mysqlIndexCandidate) {
	for _, foreignKey := range s.foreignKeys {
		if mysqlCandidateForeignKeyCoverage(candidate, foreignKey, s.semantics) != mysqlIndexCovers ||
			s.sameIndexIdentity(candidate.ref, foreignKey.ref) {
			continue
		}
		removed := false
		s.indexes = slices.DeleteFunc(s.indexes, func(index mysqlIndexCandidate) bool {
			matches := index.desired && s.sameIndexIdentity(index.ref, foreignKey.ref)
			removed = removed || matches
			return matches
		})
		if removed {
			s.removeAutoReverseRemoval(foreignKey.ref)
		}
	}
}

func (s *mysqlForeignKeyIndexSimulation) removeAutoReverseRemoval(ref difftypes.IndexRef) {
	identity := indexscope.IdentityKeyWithSemantics(s.semantics, ref)
	if _, auto := s.autoRemovalSet[identity]; !auto {
		return
	}
	delete(s.autoRemovalSet, identity)
	delete(s.reverseRemovalSet, identity)
	s.reverseRemovals = slices.DeleteFunc(s.reverseRemovals, func(removal difftypes.IndexRef) bool {
		return s.sameIndexIdentity(removal, ref)
	})
}

func (s *mysqlForeignKeyIndexSimulation) removeIndex(ref difftypes.IndexRef) {
	s.indexes = slices.DeleteFunc(s.indexes, func(candidate mysqlIndexCandidate) bool {
		return s.sameIndexIdentity(candidate.ref, ref)
	})
}

func (s *mysqlForeignKeyIndexSimulation) validateForeignKeyCoverage() error {
	for _, foreignKey := range s.foreignKeys {
		coverage, ambiguous := mysqlForeignKeyCoverage(s.indexes, foreignKey, s.semantics)
		switch coverage {
		case mysqlIndexCovers:
			continue
		case mysqlIndexCoverageAmbiguous:
			return ambiguousMySQLForeignKeyIndexError(foreignKey, ambiguous, s.dialect)
		default:
			return fmt.Errorf(
				"cannot add foreign key %q on table %q for dialect %q: every covering index is removed later in the forward plan",
				foreignKey.ref.Name,
				foreignKey.ref.TableName,
				s.dialect,
			)
		}
	}
	return nil
}

func (s *mysqlForeignKeyIndexSimulation) sameIndexIdentity(left, right difftypes.IndexRef) bool {
	return indexscope.IdentityKeyWithSemantics(s.semantics, left) ==
		indexscope.IdentityKeyWithSemantics(s.semantics, right)
}

func (s *mysqlForeignKeyIndexSimulation) tableIdentity(table string) string {
	return s.semantics.QualifiedTableIdentityKey(table)
}

func (s *mysqlForeignKeyIndexSimulation) sameColumnIdentity(left, right string) bool {
	return left != "" && right != "" &&
		s.semantics.ColumnIdentityKey(left) == s.semantics.ColumnIdentityKey(right)
}

func (s *mysqlForeignKeyIndexSimulation) tableWasCreated(table string) bool {
	_, created := s.createdTables[s.tableIdentity(table)]
	return created
}

func (s *mysqlForeignKeyIndexSimulation) markAddedColumn(table string, column *ast.ColumnNode) {
	if column == nil {
		return
	}
	tableIdentity := s.tableIdentity(table)
	columns := s.addedColumns[tableIdentity]
	if columns == nil {
		columns = make(map[string]struct{})
		s.addedColumns[tableIdentity] = columns
	}
	columns[s.semantics.ColumnIdentityKey(column.Name)] = struct{}{}
}

func (s *mysqlForeignKeyIndexSimulation) allForeignKeyColumnsWereAdded(foreignKey mysqlForeignKeyState) bool {
	columns := s.addedColumns[s.tableIdentity(foreignKey.ref.TableName)]
	for _, column := range foreignKey.columns {
		if _, added := columns[s.semantics.ColumnIdentityKey(column)]; !added {
			return false
		}
	}
	return len(foreignKey.columns) > 0
}

func mysqlCurrentKeyCandidates(schema *catalog.Database, semantics identifier.Semantics, naming descriptor.IndexNaming) []mysqlIndexCandidate {
	if schema == nil {
		return nil
	}
	candidates := make([]mysqlIndexCandidate, 0, len(schema.Indexes)+len(schema.Constraints))
	reported := make(map[difftypes.IndexRef]bool, len(schema.Indexes))
	for _, index := range schema.Indexes {
		columns, positionsKnown := mysqlindex.ForeignKeyColumns(index, naming)
		ref := difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()}
		reported[indexscope.IdentityKeyWithSemantics(semantics, ref)] = true
		candidates = append(candidates, mysqlIndexCandidate{
			ref:            ref,
			keyColumns:     columns,
			positionsKnown: positionsKnown,
			incomplete:     index.KeyPartsIncomplete,
		})
	}
	for _, constraint := range schema.Constraints {
		index := catalog.Index{Schema: constraint.Schema, TableName: constraint.TableName, Name: constraint.Name, Columns: constraint.ColumnNamesOrDefault()}
		switch constraint.Type {
		case "PRIMARY KEY":
			index.Name, index.Parts = "PRIMARY", constraint.PrimaryKeyParts
		case "UNIQUE":
		default:
			continue
		}
		ref := difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()}
		if reported[indexscope.IdentityKeyWithSemantics(semantics, ref)] {
			continue
		}
		columns, positionsKnown := mysqlindex.ForeignKeyColumns(index, naming)
		candidates = append(candidates, mysqlIndexCandidate{ref: ref, keyColumns: columns, positionsKnown: positionsKnown})
	}
	return candidates
}

func mysqlCurrentForeignKeys(schema *catalog.Database) []mysqlForeignKeyState {
	if schema == nil {
		return nil
	}
	foreignKeys := make([]mysqlForeignKeyState, 0, len(schema.Constraints))
	for _, constraint := range schema.Constraints {
		if constraint.Type != "FOREIGN KEY" {
			continue
		}
		foreignKeys = append(foreignKeys, mysqlForeignKeyState{
			ref: difftypes.IndexRef{
				Name:      constraint.Name,
				TableName: constraint.QualifiedTableName(),
			},
			columns: slices.Clone(constraint.ColumnNamesOrDefault()),
		})
	}
	return foreignKeys
}

func mysqlIndexCandidateFromNode(index *ast.IndexNode, naming descriptor.IndexNaming) mysqlIndexCandidate {
	columns := slices.Clone(index.Columns)
	if len(index.Parts) > 0 {
		columns = make([]string, len(index.Parts))
		for position, part := range index.Parts {
			columns[position] = mysqlindex.ForeignKeyColumn(catalog.IndexPart{Name: part.Name, Expr: part.Expr, Prefix: part.Prefix, Desc: part.Desc}, naming)
		}
	}
	if mysqlindex.KindOf(index.Type) != mysqlindex.Plain {
		columns = nil
	}
	return mysqlIndexCandidate{
		ref:            difftypes.IndexRef{Name: index.Name, TableName: index.Table},
		keyColumns:     columns,
		positionsKnown: true,
	}
}

func mysqlConstraintIndexCandidate(
	table,
	name string,
	constraint *ast.ConstraintNode,
	naming descriptor.IndexNaming,
) mysqlIndexCandidate {
	columns := slices.Clone(constraint.Columns)
	if len(constraint.ColumnParts) > 0 {
		columns = make([]string, len(constraint.ColumnParts))
		for position, part := range constraint.ColumnParts {
			columns[position] = mysqlindex.ForeignKeyColumn(catalog.IndexPart{Name: part.Name, Expr: part.Expr, Prefix: part.Prefix, Desc: part.Desc}, naming)
		}
	}
	return mysqlIndexCandidate{
		ref:            difftypes.IndexRef{Name: name, TableName: table},
		keyColumns:     columns,
		positionsKnown: true,
	}
}

func mysqlColumnIndexCandidate(table, name, column string) mysqlIndexCandidate {
	return mysqlIndexCandidate{
		ref:            difftypes.IndexRef{Name: name, TableName: table},
		keyColumns:     []string{column},
		positionsKnown: true,
	}
}

func mysqlForeignKeyCoverage(
	candidates []mysqlIndexCandidate,
	foreignKey mysqlForeignKeyState,
	semantics identifier.Semantics,
) (mysqlIndexCoverage, difftypes.IndexRef) {
	var ambiguous difftypes.IndexRef
	for _, candidate := range candidates {
		coverage := mysqlCandidateForeignKeyCoverage(candidate, foreignKey, semantics)
		if coverage == mysqlIndexCovers {
			return coverage, difftypes.IndexRef{}
		}
		if coverage == mysqlIndexCoverageAmbiguous && ambiguous.Name == "" {
			ambiguous = candidate.ref
		}
	}
	if ambiguous.Name != "" {
		return mysqlIndexCoverageAmbiguous, ambiguous
	}
	return mysqlIndexDoesNotCover, difftypes.IndexRef{}
}

func mysqlCandidateForeignKeyCoverage(
	candidate mysqlIndexCandidate,
	foreignKey mysqlForeignKeyState,
	semantics identifier.Semantics,
) mysqlIndexCoverage {
	if semantics.QualifiedTableIdentityKey(candidate.ref.TableName) !=
		semantics.QualifiedTableIdentityKey(foreignKey.ref.TableName) ||
		len(foreignKey.columns) == 0 {
		return mysqlIndexDoesNotCover
	}
	if candidate.positionsKnown {
		if mysqlIndexColumnsCoverForeignKey(candidate.keyColumns, foreignKey.columns, semantics) {
			return mysqlIndexCovers
		}
		return mysqlIndexDoesNotCover
	}
	if candidate.incomplete &&
		mysqlIndexColumnsCoverForeignKey(candidate.keyColumns, foreignKey.columns, semantics) {
		return mysqlIndexCoverageAmbiguous
	}
	return mysqlIndexDoesNotCover
}

func mysqlIndexColumnsCoverForeignKey(
	indexColumns,
	foreignKeyColumns []string,
	semantics identifier.Semantics,
) bool {
	if len(foreignKeyColumns) == 0 || len(indexColumns) < len(foreignKeyColumns) {
		return false
	}
	for position, column := range foreignKeyColumns {
		if indexColumns[position] == "" ||
			semantics.ColumnIdentityKey(indexColumns[position]) != semantics.ColumnIdentityKey(column) {
			return false
		}
	}
	return true
}

func mysqlIndexIdentitySet(
	refs []difftypes.IndexRef,
	semantics identifier.Semantics,
) map[difftypes.IndexRef]struct{} {
	set := make(map[difftypes.IndexRef]struct{}, len(refs))
	for _, ref := range refs {
		set[indexscope.IdentityKeyWithSemantics(semantics, ref)] = struct{}{}
	}
	return set
}

func ambiguousMySQLForeignKeyIndexError(
	foreignKey mysqlForeignKeyState,
	index difftypes.IndexRef,
	dialect string,
) error {
	return fmt.Errorf(
		"cannot determine whether incomplete index %q on table %q covers foreign key %q for dialect %q; refusing to plan backing-index cleanup",
		index.Name,
		index.TableName,
		foreignKey.ref.Name,
		platform.NormalizeDialect(dialect),
	)
}
