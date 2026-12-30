package lint

import (
	"slices"
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

type dataGuard struct {
	table, column string
	noNulls       bool
}

func refineWithPreconditions(file *File, findings []Finding, opts Options) {
	if len(findings) == 0 || file.Repeatable || !file.IsUp || file.expanded != nil {
		return
	}
	guards := fileGuards(file)
	for i := range findings {
		finding := &findings[i]
		// A preceding statement can write rows or change what a name means.
		if finding.Context == nil || finding.Context.StatementIndex != 0 || len(finding.Context.Subjects) == 0 {
			continue
		}
		if !guards.prove(finding) {
			continue
		}
		finding.Prechecked = true
		if config, ok := ruleConfigForName(finding.Rule, opts.RuleConfigs); !ok || config.Severity == "" {
			finding.Severity = SeverityInfo
		}
	}
}

type dataGuards map[dataGuard]bool

func (g dataGuards) prove(finding *Finding) bool {
	for _, subject := range finding.Context.Subjects {
		var need dataGuard
		switch finding.Rule {
		case "destructive/drop-table":
			need.table = subject.Name
		case "destructive/drop-column":
			need.table, need.column = subject.Parent, subject.Name
		case "locking/set-not-null", "data-dependent/set-not-null":
			need.table, need.column, need.noNulls = subject.Parent, subject.Name, true
		default:
			return false
		}
		if need.table == "" || !g[need] && !g[dataGuard{table: need.table}] {
			return false
		}
	}
	return true
}

func fileGuards(file *File) dataGuards {
	var guards dataGuards
	if !strings.Contains(file.Source, "atlas:txtar") && !strings.Contains(file.SQL, "+ptah") {
		return nil
	}
	guards = make(dataGuards)
	checks, err := migrator.ParseChecks(file.SQL, file.dialect)
	if err != nil {
		return nil
	}
	for _, check := range checks {
		if check.Phase == migrator.CheckPhaseBefore && check.Kind == "" {
			guards.read(check.Assert, file.dialect)
		}
	}
	archive, ok, err := migrationfile.ParseAtlasTxtar(file.Name, migrationfile.SQLText(file.Source))
	if err == nil && ok {
		for _, section := range archive.CheckFiles {
			guards.read(section.SQL, file.dialect)
		}
	}
	return guards
}

// Only a complete assertion about these rows counts. An assertion label,
// another WHERE condition or a disjunction cannot establish the same fact.
func (g dataGuards) read(sql, dialect string) {
	scan := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	var terms []string
	for {
		token := scan.NextToken()
		switch token.Type {
		case lexer.TokenWhitespace:
			continue
		case lexer.TokenComment:
			if strings.EqualFold(strings.TrimSpace(token.Value), "-- atlas:assert oneof") || strings.HasPrefix(token.Value, "/*!") {
				return
			}
		case lexer.TokenSemicolon, lexer.TokenEOF:
			if guard, ok := readGuard(terms); ok {
				g[guard] = true
			}
			if token.Type == lexer.TokenEOF {
				return
			}
			terms = nil
		default:
			terms = append(terms, token.Value)
		}
	}
}

func readGuard(words []string) (dataGuard, bool) {
	var guard dataGuard
	exists := guardPrefix(words, "SELECT", "NOT", "EXISTS", "(", "SELECT", "1", "FROM")
	switch {
	case exists:
		words = words[7:]
	case guardPrefix(words, "SELECT", "COUNT", "(", "*", ")", "=", "0", "FROM"):
		words = words[8:]
	default:
		return guard, false
	}
	if len(words) == 0 {
		return guard, false
	}
	guard.table, words = words[0], words[1:]
	if len(words) >= 2 && words[0] == "." {
		guard.table += "." + words[1]
		words = words[2:]
	}
	if len(words) > 1 && strings.EqualFold(words[0], "WHERE") {
		guard.column = words[1]
		switch {
		case guardPrefix(words[2:], "IS", "NOT", "NULL"):
			words = words[5:]
		case guardPrefix(words[2:], "IS", "NULL"):
			words = words[4:]
			guard.noNulls = true
		default:
			return guard, false
		}
	}
	if exists {
		if len(words) == 0 || words[0] != ")" {
			return guard, false
		}
		words = words[1:]
	}
	return guard, len(words) == 0 || len(words) == 2 && strings.EqualFold(words[0], "AS")
}
func guardPrefix(words []string, expected ...string) bool {
	return len(words) >= len(expected) && slices.EqualFunc(words[:len(expected)], expected, strings.EqualFold)
}
