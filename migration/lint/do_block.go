package lint

import (
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// doBlock is what an anonymous DO block runs ([lintscan.Block]).
type doBlock struct {
	statements []blockStatement
	// unread says what of the body nothing read, and is empty where the whole
	// body was read.
	unread string
}

// blockStatement is one SQL statement of a DO block. It stands at the block's
// place in the file and on its own line.
type blockStatement struct {
	Statement
	contract lintext.Statement
	// partial marks a statement the block builds when it runs, whose words are
	// known in part.
	partial bool
}

// readDoBlock reads what statement runs where it is a DO block, and returns nil
// for any other statement. attached is statement as a rule reads it: a
// directive above the block covers the statements in it, and directive reads
// one above a statement in the body.
func readDoBlock(
	statement lintext.Statement,
	attached Statement,
	directive func(comment string) ([]noLintTarget, error),
) (*doBlock, error) {
	read, ok := lintscan.ForDialect(attached.Target.Dialect).Carries(statement)
	if !ok {
		return nil, nil
	}
	block := &doBlock{unread: read.Unread}
	for _, inner := range read.Statements {
		contract := inner.Statement
		contract.Line += statement.Line - 1
		stmt, err := hostStatement(contract, attached.Index, attached.Target, directive)
		if err != nil {
			return nil, err
		}
		stmt.Span = attached.Span
		stmt.suppressedRules = slices.Concat(attached.suppressedRules, stmt.suppressedRules)
		block.statements = append(block.statements, blockStatement{Statement: stmt, contract: contract, partial: inner.Partial})
	}
	return block, nil
}

// blockFindings are the findings of the statements the file's DO blocks run.
// The rules of this package judge each as they judge a statement of the file,
// standing in the place of its block. What the other statements of the block do
// clears nothing, since a condition of the block may skip them. The rules an
// engine's owner publishes read the statements of the file alone.
func blockFindings(file *File, opts Options, rules []Rule, scope schemaScope) []Finding {
	own := slices.DeleteFunc(slices.Clone(rules), func(rule Rule) bool { return rule.owned })
	var findings []Finding
	for index := range file.Statements {
		block := file.Statements[index].block
		if block == nil {
			continue
		}
		for _, stmt := range block.statements {
			// A statement no rule reports on its own has no finding the rest
			// of the file could clear.
			if alone := inPlaceOf(file, stmt, nil, nil); len(findingsAt(alone, 0, opts, own, scope)) == 0 {
				continue
			}
			placed := inPlaceOf(file, stmt, file.Statements[:index], file.Statements[index+1:])
			reported := findingsAt(placed, index, opts, own, scope)
			if stmt.partial {
				reported = slices.DeleteFunc(reported, func(finding Finding) bool {
					return !slices.Contains(DefaultGateRules, finding.Rule)
				})
			}
			findings = append(findings, reported...)
		}
	}
	return findings
}

// inPlaceOf is file with stmt between the statements before and after. The
// constraints and generated columns a live database held at the start are left
// out: an apply that trusts them to clear a drop verifies the constraint
// afterwards, and it does so for the statements of the file alone.
func inPlaceOf(file *File, stmt blockStatement, before, after []Statement) *File {
	placed := *file
	placed.atStart = lintkit.State{}
	stmt.Index = len(before)
	placed.Statements = slices.Concat(before, []Statement{stmt.Statement}, after)
	placed.contract = []lintext.Statement{stmt.contract}
	if len(placed.Statements) == len(file.contract) {
		placed.contract = slices.Clone(file.contract)
		placed.contract[stmt.Index] = stmt.contract
	}
	return &placed
}

// findingsAt are the findings of rules about the statement at index of placed,
// in the reviewed schemas.
func findingsAt(placed *File, index int, opts Options, rules []Rule, scope schemaScope) []Finding {
	changes := fileSchemaChanges(placed, placed.dialect, scope, placed.compatibility, opts.ChangeCount, false)
	placed.Changes, placed.scopeExcluded = changes.counted, changes.excluded
	placed.stateDecided, placed.changed = changes.decided, changes.all
	return slices.DeleteFunc(scope.keepFindings(placed.scopeExcluded, runRules(placed, opts, rules)), func(finding Finding) bool {
		return finding.Context == nil || finding.Context.StatementIndex != index
	})
}
