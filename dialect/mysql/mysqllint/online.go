package mysqllint

import (
	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

func mysqlOnlineRule() lintkit.Rule {
	rule := lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "online/unproven",
			Title:    "statement does not ask MySQL to apply it online",
			Severity: lintext.Error,
			Targets:  []string{"mysql", "mariadb"},
		},
		Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
			if mysqlStatementIsOnline(stmt.Words) {
				return false, ""
			}
			return true, "this statement does not ask the server to apply it without blocking writes; " +
				"add ALGORITHM=INPLACE, LOCK=NONE (or ALGORITHM=INSTANT) so the server refuses what it " +
				"cannot do online, or apply it in a window where a table copy is acceptable"
		},
	}
	rule.AppliesToDown = true
	return rule
}

// mysqlStatementIsOnline reports whether the statement asks the server to
// apply it without blocking writes.
//
// The MySQL family needs no clause table, which is the point of asking. A
// server that cannot honor ALGORITHM=INPLACE with LOCK=NONE refuses the whole
// statement with 1845 or 1846 -- measured on MySQL 8.4.6 and MariaDB 12.3.3
// over eighteen ALTER TABLE forms -- so the guarantee is the server's rather
// than a model of it.
//
// Statements that lock nothing that exists are online for the same reason they
// are on PostgreSQL.
func mysqlStatementIsOnline(words []string) bool {
	if len(words) == 0 {
		return true
	}
	switch {
	case lintkit.IsAlterTable(words):
		algorithm, lock := alterOnlineOptions(words)
		return algorithm == "INSTANT" || algorithm == "INPLACE" && lock == "NONE"
	case lintkit.CreatesIndex(words), lintkit.HasWordPrefix(words, "DROP", "INDEX"):
		algorithm, lock := indexOnlineOptions(words)
		return algorithm == "INPLACE" && lock == "NONE"
	default:
		return lintkit.HasWordPrefix(words, "CREATE", "TABLE") ||
			lintkit.HasWordPrefix(words, "CREATE", "DATABASE") ||
			lintkit.HasWordPrefix(words, "CREATE", "SCHEMA")
	}
}

// alterOnlineOptions only reads options at clause boundaries. A column
// or a subexpression can contain the same words.
func alterOnlineOptions(words []string) (algorithm, lock string) {
	for _, i := range lintkit.ClauseStarts(words) {
		algorithm, lock = onlineOption(words, i, algorithm, lock)
	}
	return algorithm, lock
}

// indexOnlineOptions skips the key list, including functional key parts.
// Index options can follow each other without commas.
func indexOnlineOptions(words []string) (algorithm, lock string) {
	depth := 0
	for i, word := range words {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
		default:
			if depth == 0 {
				algorithm, lock = onlineOption(words, i, algorithm, lock)
			}
		}
	}
	return algorithm, lock
}

// onlineOption reads ALGORITHM and LOCK with an optional equals sign.
func onlineOption(words []string, i int, algorithm, lock string) (nextAlgorithm, nextLock string) {
	if i >= len(words) || (words[i] != "ALGORITHM" && words[i] != "LOCK") {
		return algorithm, lock
	}
	j := i + 1
	if j < len(words) && words[j] == "=" {
		j++
	}
	if j >= len(words) {
		return algorithm, lock
	}
	if words[i] == "ALGORITHM" {
		return words[j], lock
	}
	return algorithm, words[j]
}
