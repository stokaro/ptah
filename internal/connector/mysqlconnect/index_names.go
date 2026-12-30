package mysqlconnect

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/connector"
	"ptah.run/internal/mysqlsystemdb"
)

// indexNameProbe asks a MySQL-family server which index names collide, on the
// connection the caller resolves through.
type indexNameProbe struct {
	executor connector.Executor
	// table is the probe's temporary table, quoted, and qualified with a
	// database on a connection that selects none.
	table string
}

// probeTableName is the name of the probe's temporary table.
const probeTableName = "ptah_index_name_probe"

// primaryKeyName is the name the server gives a primary key's index. It
// refuses it as the name of any other key, in any letter case, with
// `ERROR 1280 (42000): Incorrect index name 'primary'`, measured on MySQL
// 8.4.13 and MariaDB 11.8.9.
const primaryKeyName = "PRIMARY"

// mysqlProbeKeyLimit is how many keys one table may carry, so it is how many
// names one probe statement can ask about.
//
// Measured on mysql:8.4.11 and mariadb:11.8.9: the sixty-fifth key answers
// `ERROR 1069 (42000): Too many keys specified; max 64 keys allowed`. One
// column of the probe table is spent per name, and the limit is on keys rather
// than columns, so it is the keys that bound a chunk.
const mysqlProbeKeyLimit = 64

// resolveIndexNames answers which of the given names the connected
// MySQL-family server treats as one index name, and so as one column name.
//
// The server compares a column name by the rule it compares an index name by,
// so one answer serves both. Measured on MySQL 8.4.13, 9.7.4 and 26.10.0 and
// MariaDB 10.11.19, 11.4.14, 11.8.9 and 12.3.3: over 13,896 pairs of names
// that differ in one character related by a case mapping or a canonical
// decomposition, a table with the two names as keys answers `ERROR 1061` for
// exactly the pairs a table with them as columns answers `ERROR 1060` for --
// 704 on MySQL and on MariaDB 10.11 and 11.4, and 1,219 on MariaDB 11.8 and
// 12.3, which compares names by another case table. No line folds an accent:
// `naive` and `naïve` are two names on every one.
//
// The two engines fold index names differently and neither fold is reachable
// through SQL, so nothing offline can partition these names -- measured on
// mysql:8.4.11 and mariadb:11.8.9, MySQL collides `İ`/`i` and `K`(U+212A)/`K`
// while MariaDB collides `I`/`ı` and `Σ`/`ς`, each accepting what the other
// refuses. What is reachable is the collision itself: a table carrying both
// names as keys either exists or answers `Duplicate key name`.
//
// Two ASCII names need no probe to compare them. Both engines fold ASCII
// identically and Ptah folds it the same way, so those names are already
// answered and a schema carrying no other kind reaches no server at all --
// which is every ordinary schema, and the reason this costs nothing in the
// common case (stokaro/ptah#2768).
//
// PRIMARY is not paired with the other names either. It is the name of every
// primary key's index, and no other key may take it, so the server cannot be
// asked about it and no other index name pairs with it. On a connection to a
// whole server, the probe's table is created in a database the server holds;
// see [probeTable].
func resolveIndexNames(
	ctx context.Context,
	executor connector.Executor,
	info catalog.ServerInfo,
	names []string,
) (identifier.Semantics, error) {
	offline := info.IdentifierSemantics.Normalize(info.Dialect)

	candidates := connector.NormalizedNames(names)
	beyondASCII := beyondASCIINames(candidates)
	if len(beyondASCII) == 0 {
		return offline, nil
	}
	table, held, err := probeTable(ctx, executor, info, candidates)
	if err != nil {
		return identifier.Semantics{}, err
	}
	if !held {
		return offline, nil
	}
	classes := newNameClasses(candidates)
	if err := (indexNameProbe{executor: executor, table: table}).chunks(ctx, classes.asciiNames(), beyondASCII, classes); err != nil {
		return identifier.Semantics{}, err
	}
	resolved := identifier.ForMySQLFamilyResolvedNames(info.Dialect, classes.resolved())
	// The classes answer how names compare; the database an unqualified name
	// is in is still the connection's. Without it, a grant read on
	// mn_é.a keys its table under mn_é while a revoke written on a keys it under
	// no database, and measured on MySQL 8.4.13 a comparison of a database
	// with a non-ASCII name reported a declared REVOKE as synced and planned a
	// declared GRANT again on every run (stokaro/ptah#6876).
	resolved.DefaultSchema = offline.DefaultSchema
	return resolved, nil
}

// probeTable is the probe's temporary table, as a statement names it.
//
// A connection that selects a database creates it there. A connection to a
// whole server selects none, and an unqualified CREATE TEMPORARY TABLE fails
// on it with `Error 1046 (3D000): No database selected`, so the table goes in
// a database the server holds and the comparison names among names: the first
// in byte order, so every run picks the same one. A temporary table is the
// session's alone whatever database holds it, and a key name is unique per
// table, so which database it is changes no answer. held is false when the
// server holds no database the comparison names: the comparison then pairs no
// index the server holds, and Ptah's own folding answers for the names of
// the indexes it would create.
func probeTable(
	ctx context.Context,
	executor connector.Executor,
	info catalog.ServerInfo,
	names []string,
) (table string, held bool, err error) {
	if !info.WholeServer || info.Schema != "" {
		return quoteMySQLIdentifier(probeTableName), true, nil
	}
	rows, err := executor.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA")
	if err != nil {
		return "", false, fmt.Errorf("resolve MySQL-family index names: list the databases: %w", err)
	}
	defer rows.Close()
	var databases []string
	for rows.Next() {
		var database string
		if err := rows.Scan(&database); err != nil {
			return "", false, fmt.Errorf("resolve MySQL-family index names: list the databases: %w", err)
		}
		if slices.Contains(names, database) && !mysqlsystemdb.IsMySQLSystemDatabase(database) {
			databases = append(databases, database)
		}
	}
	if err := rows.Err(); err != nil {
		return "", false, fmt.Errorf("resolve MySQL-family index names: list the databases: %w", err)
	}
	if len(databases) == 0 {
		return "", false, nil
	}
	return quoteMySQLIdentifier(slices.Min(databases)) + "." + quoteMySQLIdentifier(probeTableName), true, nil
}

// asciiNames keeps one representative per ASCII class. The candidates are
// sorted, so the first spelling is the class key just as in merge.
func (n *nameClasses) asciiNames() []string {
	var result []string
	first := make(map[string]string)
	for _, name := range n.names {
		if !isASCIIName(name) {
			continue
		}
		key := strings.ToLower(name)
		if earlier, exists := first[key]; exists {
			n.keys[name] = earlier
			continue
		}
		first[key] = name
		if !strings.EqualFold(name, primaryKeyName) {
			result = append(result, name)
		}
	}
	return result
}

// chunks covers every pair involving a non-ASCII name. Two half-sized
// blocks fit in one table. Fill any space next to a block with ASCII names.
func (p indexNameProbe) chunks(ctx context.Context, ascii, other []string, classes *nameClasses) error {
	if len(ascii)+len(other) <= mysqlProbeKeyLimit {
		return p.set(ctx, slices.Concat(other, ascii), classes)
	}
	blocks := slices.Collect(slices.Chunk(other, mysqlProbeKeyLimit/2))
	for n, block := range blocks {
		for _, otherBlock := range blocks[n+1:] {
			if err := p.set(ctx, slices.Concat(block, otherBlock), classes); err != nil {
				return err
			}
		}
		for names := range slices.Chunk(ascii, mysqlProbeKeyLimit-len(block)) {
			if err := p.set(ctx, slices.Concat(block, names), classes); err != nil {
				return err
			}
		}
	}
	return nil
}

// set removes known duplicates before asking about this batch. If any pair
// collides, locate the first colliding prefix, then the earlier member of
// the pair within that otherwise unique prefix. Each search halves the
// remaining range, so a single collision takes logarithmic round trips.
func (p indexNameProbe) set(ctx context.Context, chunk []string, classes *nameClasses) error {
	seen := make(map[string]bool)
	remaining := slices.DeleteFunc(chunk, func(name string) bool {
		key := classes.keys[name]
		duplicate := seen[key]
		seen[key] = true
		return duplicate
	})
	for len(remaining) > 1 {
		distinct, err := p.keysCoexist(ctx, remaining)
		if err != nil || distinct {
			return err
		}
		right, err := p.firstCollision(ctx, remaining, nil)
		if err != nil {
			return err
		}
		left, err := p.firstCollision(ctx, remaining[:right], remaining[right:right+1])
		if err != nil {
			return err
		}
		classes.merge(remaining[left], remaining[right])
		remaining = slices.Delete(remaining, right, right+1)
	}
	return nil
}

// firstCollision requires a known collision in names with extra appended.
// It returns the index whose inclusion first makes a prefix collide.
func (p indexNameProbe) firstCollision(ctx context.Context, names, extra []string) (int, error) {
	low, high := 1-len(extra), len(names)-1
	for low < high {
		mid := low + (high-low)/2
		distinct, err := p.keysCoexist(ctx, slices.Concat(names[:mid+1], extra))
		if err != nil {
			return 0, err
		}
		if distinct {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low, nil
}

// keysCoexist reports whether the server accepts every name as a key
// on one table.
//
// The table is TEMPORARY, so it is this session's alone and gone when the
// connection closes, and it gives the probe exactly the namespace the question
// is about: a MySQL-family index name is unique per table, not per schema.
//
// A refusal that is not the duplicate-name answer is returned rather than read
// as "they collide". Losing the connection, or lacking the privilege to create
// a temporary table, must not look like an equivalence the server reported.
func (p indexNameProbe) keysCoexist(
	ctx context.Context,
	chunk []string,
) (bool, error) {
	var columns, keys strings.Builder
	for position, name := range chunk {
		if position > 0 {
			columns.WriteString(", ")
			keys.WriteString(", ")
		}
		fmt.Fprintf(&columns, "c%d INT", position)
		fmt.Fprintf(&keys, "KEY %s (c%d)", quoteMySQLIdentifier(name), position)
	}
	if _, err := p.executor.ExecContext(ctx, "DROP TEMPORARY TABLE IF EXISTS "+p.table); err != nil {
		return false, fmt.Errorf("resolve MySQL-family index names: clear the probe table: %w", err)
	}
	statement := fmt.Sprintf("CREATE TEMPORARY TABLE %s (%s, %s)", p.table, columns.String(), keys.String())
	if _, err := p.executor.ExecContext(ctx, statement); err != nil {
		if isMySQLDuplicateKeyName(err) {
			return false, nil
		}
		return false, fmt.Errorf("resolve MySQL-family index names: ask the server: %w", err)
	}
	if _, err := p.executor.ExecContext(ctx, "DROP TEMPORARY TABLE IF EXISTS "+p.table); err != nil {
		return false, fmt.Errorf("resolve MySQL-family index names: clear the probe table: %w", err)
	}
	return true, nil
}

// isMySQLDuplicateKeyName reports whether an error is the server saying two of
// the names are one name.
//
// Matched on the vendor code rather than the sentence, because the sentence
// carries the offending identifier and is localized; 1061 is the code both
// engines answer.
func isMySQLDuplicateKeyName(err error) bool {
	return strings.Contains(err.Error(), "Error 1061") ||
		strings.Contains(err.Error(), "1061 (42000)")
}

// quoteMySQLIdentifier renders a name as a MySQL-family quoted identifier.
func quoteMySQLIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// beyondASCIINames is the subset a server has to be asked about.
func beyondASCIINames(names []string) []string {
	beyond := make([]string, 0, len(names))
	for _, name := range names {
		if !isASCIIName(name) {
			beyond = append(beyond, name)
		}
	}
	return beyond
}

// isASCIIName reports whether every byte is ASCII, which for UTF-8 is the same
// question as whether every rune is.
func isASCIIName(name string) bool {
	for index := range len(name) {
		if name[index] >= 0x80 {
			return false
		}
	}
	return true
}

// nameClasses accumulates the equivalence classes a probe reports.
//
// It starts with every name in its own class and merges on each collision the
// server names, which is the order the probe discovers them in. The key of a
// class is its smallest member, which is the canonical form
// [identifier.Semantics] requires: a key must itself be one of the names, and
// must be the least of its class.
type nameClasses struct {
	names []string
	keys  map[string]string
}

func newNameClasses(names []string) *nameClasses {
	classes := &nameClasses{names: slices.Clone(names), keys: make(map[string]string, len(names))}
	for _, name := range names {
		classes.keys[name] = name
	}
	return classes
}

// merge records that the server treats two names as one, re-keying the whole
// joined class onto its smallest member.
func (n *nameClasses) merge(left, right string) {
	leftKey, rightKey := n.keys[left], n.keys[right]
	if leftKey == rightKey {
		return
	}
	winner := min(leftKey, rightKey)
	loser := max(leftKey, rightKey)
	for name, key := range n.keys {
		if key == loser {
			n.keys[name] = winner
		}
	}
}

// resolved renders the classes as the sorted mapping the semantics take.
func (n *nameClasses) resolved() []identifier.ResolvedName {
	resolved := make([]identifier.ResolvedName, 0, len(n.names))
	for _, name := range n.names {
		resolved = append(resolved, identifier.ResolvedName{Name: name, Key: n.keys[name]})
	}
	slices.SortFunc(resolved, func(a, b identifier.ResolvedName) int {
		return strings.Compare(a.Name, b.Name)
	})
	return resolved
}
