// Package mysql serves the mysql routine grammar to the SQL reader.
package mysql

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/routineext"
)

// Services returns the grammars, header reader, and conversion this owner supplies.
func Services() routineext.Services {
	return routineext.Services{Grammars: []string{descriptor.RoutineCompoundStatement}, Converter: converter{}, Syntax: syntax{}}
}

type converter struct{}

// externalLanguages is each dialect's routine languages other than SQL, the
// ExternalLanguages of its [descriptor.RoutineGrammar], which the database
// reader and the renderer read too.
var externalLanguages = descriptortable.New(func(described descriptor.Dialect) []string {
	return described.Grammar.Routines.ExternalLanguages
})

// Convert converts a routine the compound-statement routine grammar
// read.
//
// The options are the routine's characteristics. They carry the security mode,
// the volatility and the data access, which [mysqlroutine.FromCharacteristics]
// reads, so a routine written in SQL states what the same routine read back
// from the server reports. A mode or a
// volatility the statement does not write stays empty, and the target's own
// applies. They carry the language too: a routine in a language the dialect
// runs besides SQL has its source as the body, and one in a language it does
// not run is refused.
func (converter) Convert(request routineext.Request) (schemamodel.Function, error) {
	node := request.Node
	characteristics := make([]string, 0, len(node.Options))
	for _, option := range node.Options {
		characteristics = append(characteristics, option.Text)
	}
	stated := mysqlroutine.FromCharacteristics(characteristics)
	language, err := mysqlroutine.LanguageFromCharacteristics(characteristics, externalLanguages.Get(node.Dialect))
	if err != nil {
		return schemamodel.Function{}, err
	}
	function := schemamodel.Function{
		Name:       request.Name,
		Kind:       string(node.Kind),
		Parameters: node.Parameters,
		Returns:    node.Returns,
		Language:   language,
		Security:   stated.Security,
		Volatility: stated.Volatility,
		DataAccess: stated.DataAccess,
		Body:       body(node.Body.SQL, language),
		Comment:    node.Comment,
		SQLMode:    node.SQLMode,
	}
	function.Canonicalize()
	return function, nil
}

// body is the body a routine in language stores: an SQL body without the
// space around it, and the source of a routine in another language as
// written, since the server keeps that source byte for byte and reads it back
// with its spaces.
func body(text, language string) string {
	if mysqlroutine.External(language) {
		return text
	}
	return strings.TrimSpace(text)
}
