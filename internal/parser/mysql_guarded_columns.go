package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// refuseGuardedColumnAttributes catches schema-changing column attributes that
// mysqldump puts inside executable comments. Column type and default parsing
// pass over ordinary comments, so check the source span after reading it.
func (p *Parser) refuseGuardedColumnAttributes(table *ast.CreateTableNode, column string, start int) error {
	if !p.readsSessionSQLMode() {
		return nil
	}
	end := p.current.Start
	if start >= end || !strings.Contains(p.input[start:end], "!") {
		return nil
	}
	scanner := p.lexer.Range(start, end)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if option := guardedColumnOption(token); option != "" {
			subject := fmt.Sprintf("column %q", column)
			if table != nil {
				subject += fmt.Sprintf(" of table %q", table.Name)
			}
			return ptaherr.At(token.Start, fmt.Errorf("%w: %s has a version-guarded %s attribute, which Ptah does not model",
				ptaherr.ErrUnsupportedFeature, subject, option))
		}
	}
	return nil
}

func guardedColumnOption(token lexer.Token) string {
	if token.Type != lexer.TokenUnknown {
		return ""
	}
	start, end, guarded := executableCommentBody(token.Value)
	if !guarded {
		return ""
	}
	body := strings.Fields(token.Value[start:end])
	if len(body) == 0 {
		return ""
	}
	switch option := strings.ToUpper(body[0]); option {
	case "SRID", "INVISIBLE":
		return option
	}
	return ""
}
