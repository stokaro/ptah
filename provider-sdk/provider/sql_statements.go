package provider

import (
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// SQLStatementsFeature lets a FRAGMENTS engine decode top-level declarations
// of standalone objects through DecodeSource. The host captures only the
// statements whose opening words the engine claims. Both peers list the
// feature before the claims cross the wire.
const SQLStatementsFeature = "source.sql-statements"

func validateSQLStatements(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), SQLStatementsFeature)
	claims := engine.GetSqlSchema().GetStatements()
	if listed != (len(claims) != 0) {
		return sqlSchemaError("an engine claims SQL statements exactly when it lists " + SQLStatementsFeature)
	}
	if !listed {
		return nil
	}
	if !slices.Contains(description.GetFeatures(), SQLStatementsFeature) ||
		!slices.Contains(description.GetFeatures(), DecodeSourceFeature) ||
		engine.GetSqlSchema().GetMode() != protocol.SQLSchemaDeclaration_FRAGMENTS {
		return sqlSchemaError("SQL statement claims need FRAGMENTS mode and provider source decoding with " + SQLStatementsFeature)
	}
	for i, claim := range claims {
		words := claim.GetWords()
		if len(words) < 2 || strings.TrimSpace(claim.GetSelector()) == "" || len(claim.GetModels()) == 0 {
			return sqlSchemaError("incomplete SQL statement claim")
		}
		for _, word := range words {
			if !clauseWord(word) {
				return sqlSchemaError("a SQL statement claim word is not one upper-case word")
			}
		}
		for _, previous := range claims[:i] {
			common := min(len(words), len(previous.GetWords()))
			if slices.Equal(words[:common], previous.GetWords()[:common]) || previous.GetSelector() == claim.GetSelector() {
				return sqlSchemaError("overlapping SQL statement claims or duplicate claim selector")
			}
		}
		for j, kind := range claim.GetModels() {
			model := findValueModel(description, engine.GetId(), kind, protocol.ValueInput_DESIRED)
			if !slices.Contains(model.GetSourceFormats(), protocol.SourceDocument_SQL) || slices.Contains(claim.GetModels()[:j], kind) {
				return sqlSchemaError("a SQL statement claim names an unknown, duplicate or non-SQL desired model")
			}
		}
	}
	return nil
}

func negotiateSQLStatements(engine *protocol.Engine, hostFeatures []string) {
	if !slices.Contains(hostFeatures, SQLStatementsFeature) && engine.GetSqlSchema() != nil {
		engine.SqlSchema.Statements = nil
	}
}

func validateSQLStatementFragments(description *protocol.Description, engine string, document *protocol.SourceDocument, models map[string]bool) error {
	var declaring *protocol.Engine
	for _, declared := range description.GetEngines() {
		if declared.GetId() == engine {
			declaring = declared
		}
	}
	for _, fragment := range document.GetFragments() {
		claim := fragment.GetSqlStatement()
		if claim == nil {
			if document.GetFormat() == protocol.SourceDocument_SQL && len(declaring.GetSqlSchema().GetStatements()) != 0 &&
				fragment.GetSqlTableClause() == nil {
				return sourceError("SQL fragment is missing its negotiated statement claim")
			}
			continue
		}
		if !slices.ContainsFunc(declaring.GetSqlSchema().GetStatements(), func(declared *protocol.SQLStatementClaim) bool {
			return proto.Equal(declared, claim)
		}) || fragment.GetSelector() != claim.GetSelector() {
			return sourceError("SQL statement fragment changed its negotiated claim")
		}
		if fragment.GetBindingId() != "" || fragment.GetSubject() != nil || fragment.GetInheritedAttributes() != nil {
			return sourceError("SQL statement fragment carries a binding, subject, or inherited attributes")
		}
		if !opensSQLStatement(fragment.GetSql(), claim.GetWords()) {
			return sourceError("SQL statement fragment does not open with its claim's words")
		}
		for _, kind := range claim.GetModels() {
			if !models[kind] {
				return sourceError("SQL statement fragment model is outside document scope")
			}
		}
	}
	return nil
}

// opensSQLStatement checks only the claimed prefix. The shared frontend and
// the provider's own grammar decide how to read the rest of the statement.
func opensSQLStatement(text string, words []string) bool {
	for _, word := range words {
		text = afterSQLTrivia(text)
		if !opensWith(text, []string{word}) {
			return false
		}
		text = text[len(word):]
	}
	return true
}

func afterSQLTrivia(text string) string {
	for {
		text = strings.TrimLeft(text, " \t\r\n\f\v")
		switch {
		case strings.HasPrefix(text, "--"):
			line := strings.IndexAny(text, "\r\n")
			if line < 0 {
				return ""
			}
			text = text[line:]
		case strings.HasPrefix(text, "/*"):
			text = afterSQLBlockComment(text[2:])
		default:
			return text
		}
	}
}

func afterSQLBlockComment(text string) string {
	depth := 1
	for len(text) > 1 {
		switch text[:2] {
		case "/*":
			depth++
			text = text[2:]
		case "*/":
			depth--
			text = text[2:]
			if depth == 0 {
				return text
			}
		default:
			text = text[1:]
		}
	}
	return ""
}
