// Package concurrentindex decides which index additions a PostgreSQL-family
// target should build with CREATE INDEX CONCURRENTLY.
//
// It exists because that decision is needed in two places that cannot share a
// caller. The versioned generator writes migration files; the declarative
// surfaces (`schema apply`, `schema diff`, and the plan simulation) render
// statements directly. Both have the same three inputs -- the comparison, the
// desired description, and the live catalog -- and a second implementation of
// the rule is a second answer that can disagree with the first.
//
// The rule cannot live in the planner, which is the layer that looks like it
// should own it. Two of the gates below are facts the planner does not have:
// whether a table is a partitioned parent is a CATALOG fact, and whether the
// operator turned concurrent builds off is a MODE the planner cannot see. A
// planner-level shortcut was built and the generator's own tests refused it on
// exactly those two rows (stokaro/ptah#2019).
package concurrentindex

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/indexscope"
)

// TableFacts is what the live catalog says about one table, reduced to the two
// answers a concurrency decision needs.
type TableFacts struct {
	// Partitioned reports a PostgreSQL partitioned parent (relkind 'p'), which
	// has no concurrent index form at all.
	Partitioned bool
	// Populated reports a table that holds rows, or one whose row statistics
	// could not be read -- the unknown case counts as populated, because
	// guessing "empty" is the guess that takes the lock.
	Populated bool
}

// TableIndex answers table facts by either spelling an index ref can use.
type TableIndex struct {
	qualified map[string]TableFacts
	bare      map[string]TableFacts
}

// Lookup answers for the qualified spelling first, then the bare one. The
// second return distinguishes "this table is not partitioned" from "the catalog
// does not describe this table", which are different answers to a caller that
// must not build concurrently on a parent it cannot see.
func (idx TableIndex) Lookup(tableName string) (TableFacts, bool) {
	if facts, ok := idx.qualified[tableName]; ok {
		return facts, true
	}
	facts, ok := idx.bare[tableName]
	return facts, ok
}

// IndexTableFacts indexes a read schema by both spellings an index ref can use.
func IndexTableFacts(dbSchema *catalog.Database) TableIndex {
	index := TableIndex{
		qualified: make(map[string]TableFacts),
		bare:      make(map[string]TableFacts),
	}
	if dbSchema == nil {
		return index
	}
	for _, table := range dbSchema.Tables {
		facts := TableFacts{
			Partitioned: table.Partitioned,
			Populated:   table.Populated(),
		}
		mergeTableFacts(index.qualified, table.QualifiedName(), facts)
		if table.Schema != "" {
			mergeTableFacts(index.bare, table.Name, facts)
		}
	}
	return index
}

// mergeTableFacts folds one more candidate into a spelling that several tables
// answer to.
//
// The two halves fold in OPPOSITE directions on purpose. A spelling is treated
// as partitioned only if every table answering to it is, because excluding a
// table that is not a parent costs a lock that was avoidable; and as populated
// if any is, because building concurrently on an empty table costs nothing while
// the reverse takes the lock this exists to avoid.
func mergeTableFacts(into map[string]TableFacts, key string, facts TableFacts) {
	previous, seen := into[key]
	if !seen {
		into[key] = facts
		return
	}
	into[key] = TableFacts{
		Partitioned: previous.Partitioned && facts.Partitioned,
		Populated:   previous.Populated || facts.Populated,
	}
}

// DeclaredRefs is the index additions the DESCRIPTION asked to build
// concurrently.
//
// `CREATE INDEX CONCURRENTLY` survives parsing into
// [ptah.run/core/schemamodel.Index.Concurrently], and until this existed
// nothing carried the answer to the planner: a `.sql` desired state asking for
// the non-locking build was planned as a locking one, silently, which on a table
// large enough for the request to be worth making is the difference between a
// migration and an outage (stokaro/ptah#2019).
//
// Two gates apply, and they are the ones the generator's tests already proved
// it needs:
//
//   - a target whose grammar has no concurrent build, as its descriptor
//     states, or one without [capability.CreateIndexConcurrently], keeps the
//     plain build;
//   - a partitioned parent is EXCLUDED rather than refused, because PostgreSQL
//     supports no concurrent form for relkind 'p' and refusing would leave a
//     project with a partitioned table unable to plan an index change at all.
//
// A caller that has turned concurrent builds off must not call this. Turning
// them off is an operator's instruction, and a description does not overrule it.
//
// The "table already holds rows" filter that the generator's heuristic applies
// is deliberately NOT applied here. That heuristic guesses what the operator
// would have wanted; a declaration is not guessing, so an index declared
// concurrent on an empty table is still built concurrently.
func DeclaredRefs(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	dbSchema *catalog.Database,
	info catalog.ServerInfo,
) []difftypes.IndexRef {
	if described, _ := platform.Lookup(info.Dialect); !described.ConcurrentIndexes || !info.Capabilities.Has(capability.CreateIndexConcurrently) {
		return nil
	}
	declared := declaredIdentities(desired, identifier.ForDialect(info.Dialect))
	if len(declared) == 0 {
		return nil
	}
	tables := planTables(diff, desired, dbSchema, info.Dialect)
	var refs []difftypes.IndexRef
	for _, ref := range diff.IndexAdditions() {
		identity := indexscope.IdentityKeyWithSemantics(identifier.ForDialect(info.Dialect), ref)
		if _, asked := declared[identity]; !asked {
			continue
		}
		if facts, known := tables.lookup(ref.TableName); known && facts.Partitioned {
			continue
		}
		refs = append(refs, ref)
	}
	return refs
}

// declaredIdentities is the identity of every index the description asked to
// build concurrently, in the key space index refs use.
//
// The lookup is built here rather than through [indexscope.NewResolver] because
// that constructor VALIDATES the whole diff, and an addition it cannot attribute
// to the target schema is its error to report at planning time, in its own
// words. Reporting it from a policy decision three steps earlier replaces a
// planner's diagnostic with one about concurrency, for a diff that has nothing
// to do with it.
func declaredIdentities(
	desired *schemamodel.Database,
	semantics identifier.Semantics,
) map[difftypes.IndexRef]struct{} {
	if desired == nil {
		return nil
	}
	owners := desired.IndexOwners()
	identities := make(map[difftypes.IndexRef]struct{})
	for position, index := range desired.Indexes {
		if !index.Concurrently {
			continue
		}
		identities[indexscope.IdentityKeyWithSemantics(semantics, difftypes.IndexRef{
			Name:      index.Name,
			TableName: owners[position],
		})] = struct{}{}
	}
	return identities
}

// MergeRefs is the union of two ref lists, in the order the first names them and
// then the second, without repeating one both name.
func MergeRefs(first, second []difftypes.IndexRef) []difftypes.IndexRef {
	if len(second) == 0 {
		return first
	}
	seen := make(map[difftypes.IndexRef]struct{}, len(first)+len(second))
	merged := make([]difftypes.IndexRef, 0, len(first)+len(second))
	for _, ref := range slices.Concat(first, second) {
		if _, repeated := seen[ref]; repeated {
			continue
		}
		seen[ref] = struct{}{}
		merged = append(merged, ref)
	}
	return merged
}

// planTableIndex also resolves a connection's default schema. The reader
// omits its qualifier, while a declaration can spell it out.
type planTableIndex struct {
	catalog   TableIndex
	semantics identifier.Semantics
	parents   map[string]bool
}

func planTables(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, dialect string) planTableIndex {
	idx := planTableIndex{catalog: IndexTableFacts(current), semantics: diff.EffectiveIdentifierSemantics(dialect), parents: make(map[string]bool)}
	key := idx.semantics.QualifiedTableIdentityKey
	if current != nil {
		for _, table := range current.Tables {
			if table.Partitioned {
				idx.parents[key(table.QualifiedName())] = true
			}
		}
	}
	// A parent created by this plan has no catalog entry.
	if desired != nil {
		for _, table := range desired.Tables {
			if _, present, _ := table.Facets.Get(pgtable.PartitionKind); present {
				idx.parents[key(table.QualifiedName())] = true
			}
		}
	}
	return idx
}

func (idx planTableIndex) lookup(name string) (TableFacts, bool) {
	if idx.parents[idx.semantics.QualifiedTableIdentityKey(name)] {
		return TableFacts{Partitioned: true}, true
	}
	return idx.catalog.Lookup(name)
}

// CheckCreates refuses explicit concurrent builds on partitioned parents
// before applying the plan or publishing a migration.
func CheckCreates(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, dialect string) error {
	refs, err := OrderedBuilds(diff, desired, dialect, diff.IndexAdditions(), Requested)
	if err != nil {
		return err
	}
	return planTables(diff, desired, current, dialect).checkParents(refs, "CREATE INDEX CONCURRENTLY", "diff.concurrent_index.create", "diff.concurrent_index")
}

// CheckDrops checks only the removals that take the concurrent form.
func CheckDrops(refs []difftypes.IndexRef, diff *difftypes.SchemaDiff, current *catalog.Database, dialect string) error {
	return planTables(diff, nil, current, dialect).checkParents(refs, "DROP INDEX CONCURRENTLY", "diff.concurrent_index.drop", "diff.concurrent_index_drop")
}

// Policy selects the operator's requests for concurrent statements.
type Policy struct {
	Create bool
	Drop   bool
}

// Resolve checks explicit requests and selects the standalone concurrent drops.
func (p Policy) Resolve(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, dialect string) ([]difftypes.IndexRef, error) {
	if p.Create {
		if err := CheckCreates(diff, desired, current, dialect); err != nil {
			return nil, err
		}
	}
	if !p.Drop {
		return nil, nil
	}
	refs := StandaloneDrops(diff, current, dialect)
	return refs, CheckDrops(refs, diff, current, dialect)
}

// StandaloneDrops excludes index replacements and removals owned by constraints.
func StandaloneDrops(diff *difftypes.SchemaDiff, current *catalog.Database, dialect string) []difftypes.IndexRef {
	// Match the planner's own redefinition test (indexscope conflict semantics),
	// not plain struct equality: two refs differing only in identifier case are
	// the same index on a case-insensitive target, and treating them as distinct
	// here would route a rebuild's drop into the wrong migration file.
	additions := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(dialect),
		diff.IndexAdditions(),
	)
	constraintBacked := diff.ConstraintBackedIndexRemovalSet()
	removed := removedIndexOwners(diff, current, dialect)
	var refs []difftypes.IndexRef
	for _, ref := range diff.IndexRemovals() {
		if additions.Contains(ref) || removed(ref) {
			continue
		}
		if _, ownedByConstraint := constraintBacked[ref]; ownedByConstraint {
			continue
		}
		refs = append(refs, ref)
	}

	return refs
}

func (idx planTableIndex) checkParents(refs []difftypes.IndexRef, statement, configKey, yamlKey string) error {
	var offending []string
	for _, ref := range refs {
		facts, known := idx.lookup(ref.TableName)
		if !known || !facts.Partitioned {
			continue
		}
		offending = append(offending, fmt.Sprintf("%q on %q", ref.Name, ref.TableName))
	}
	if len(offending) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%s requested by %s cannot be generated for partitioned table(s): %s; "+
			"PostgreSQL refuses a concurrent index statement on a partitioned parent (SQLSTATE 0A000). "+
			"Unset %s in atlas.hcl or %s in ptah.yaml to generate the plain, transactional statement, or manage the index per partition "+
			"(CREATE INDEX ... ON ONLY the parent, CREATE INDEX CONCURRENTLY on each partition, then ALTER INDEX ... ATTACH PARTITION)",
		statement,
		configKey,
		strings.Join(offending, ", "),
		configKey, yamlKey,
	)
}

// ResolveForTarget checks only operations the filtered plan would perform.
// A project can request concurrent builds without adding any indexes.
func (p Policy) ResolveForTarget(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, dialect string, caps capability.Capabilities) ([]difftypes.IndexRef, error) {
	drops, err := p.Resolve(diff, desired, current, dialect)
	if err != nil {
		return nil, err
	}
	var creates []difftypes.IndexRef
	if p.Create {
		creates = diff.IndexAdditions()
	}
	return drops, RequireCapabilities(dialect, caps, creates, drops)
}

// RequireCapabilities refuses to turn a requested concurrent operation into
// a blocking statement. The configuration files spell their keys differently.
func RequireCapabilities(dialect string, caps capability.Capabilities, creates, drops []difftypes.IndexRef) error {
	if caps.Len() == 0 {
		caps = capability.ForDialect(dialect)
	}
	desc, _ := platform.Lookup(dialect)
	if len(creates) > 0 && (!desc.ConcurrentIndexes || !caps.Has(capability.CreateIndexConcurrently)) {
		return fmt.Errorf("CREATE INDEX CONCURRENTLY requested by diff.concurrent_index.create cannot be generated for dialect %q: target capability %s is unavailable. "+
			"In ptah.yaml, unset diff.concurrent_index", dialect, capability.CreateIndexConcurrently)
	}
	if len(drops) > 0 && (!desc.ConcurrentIndexes || !caps.Has(capability.DropIndexConcurrently)) {
		return fmt.Errorf("DROP INDEX CONCURRENTLY requested by diff.concurrent_index.drop cannot be generated for dialect %q: target capability %s is unavailable. "+
			"In ptah.yaml, unset diff.concurrent_index_drop", dialect, capability.DropIndexConcurrently)
	}
	return nil
}
