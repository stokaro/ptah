package atlasfilter

import (
	"strings"

	"ptah.run/catalog"
)

// foldPatterns makes each pattern meet a name without regard to letter case
// on a target that compares database and table names that way, as folding
// says ([catalog.ServerInfo.NameFolding]).
//
// A MySQL or MariaDB server started with lower_case_table_names 1 or 2 reads
// M_SALES and m_sales as one database, and T and t as one table, and the read
// that --schemas selects follows it. Held to its spelling, a selector meets
// neither: beside `--schemas M_SALES`, `--exclude M_SALES.t` matches nothing,
// and the plan drops the table it names. The pattern and the name are both
// lower-cased, the rule [ptah.run/internal/mysqlname.Names.Same] states, so s
// and ſ stay apart.
//
// The fold covers every part of a pattern. Such a server compares column,
// index, check, routine and event names without regard to case at any
// setting. MariaDB keeps the triggers trg and TRG apart, and only an
// exclusion names a trigger, where meeting one more spelling leaves one more
// object alone.
func foldPatterns(patterns []resourcePattern, folding catalog.NameFolding) {
	if folding != catalog.NameFoldingFolds {
		return
	}
	for i := range patterns {
		patterns[i].glob = strings.ToLower(patterns[i].glob)
		patterns[i].folded = true
	}
}
