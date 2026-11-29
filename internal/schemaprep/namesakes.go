package schemaprep

import (
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlname"
)

// refuseHeldNamesakes refuses a read that holds two databases, or two
// relations of one database, that a server folding names reads as one; see
// [mysqlname.FoldedNamesakeError]. Only a rule that refuses them asks
// ([NameRule.namesakes]). The built-in MySQL-family reader refuses such a read
// itself; this holds a comparison to the same rule whatever reader described
// the server, an executable provider's included.
func refuseHeldNamesakes(rule NameRule, read ReadNames) error {
	if !rule.namesakes {
		return nil
	}
	if names := mysqlname.HeldNamesakes(distinctNames(append([]string{read.Session}, read.Databases...))); names != nil {
		return &mysqlname.FoldedNamesakeError{Names: names}
	}
	// The databases of a read are one name each by now, so the relations are
	// grouped by the name the fold reads their database as.
	byDatabase := make(map[string][]string)
	for _, relation := range read.Relations {
		database := strings.TrimSpace(relation.Database)
		if database == "" {
			database = read.Session
		}
		folded := mysqlname.Lowered(database)
		byDatabase[folded] = append(byDatabase[folded], catalog.QualifyTableName(database, relation.Name))
	}
	for _, database := range slices.Sorted(maps.Keys(byDatabase)) {
		if names := mysqlname.HeldNamesakes(byDatabase[database]); names != nil {
			return &mysqlname.FoldedNamesakeError{Names: names}
		}
	}
	return nil
}

// Namesakes are the spellings among held that rule reads as name, sorted,
// where they are more than one and rule refuses them: two names a server that
// folds names holds apart and reads as one ([mysqlname.FoldedNamesakeError]).
// It is nil under every other rule, and where name meets one spelling or none.
func (r NameRule) Namesakes(name string, held []string) []string {
	if !r.namesakes {
		return nil
	}
	var met []string
	for _, spelling := range distinctNames(held) {
		if r.same(name, spelling) {
			met = append(met, spelling)
		}
	}
	if len(met) < 2 {
		return nil
	}
	slices.Sort(met)
	return met
}
