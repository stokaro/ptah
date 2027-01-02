package compare

import (
	"cmp"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/lexer"
)

// defaultDatabaseEngine is the engine a ClickHouse database has where its read
// states none; a read of a whole server leaves it out.
const defaultDatabaseEngine = "Atomic"

// DatabaseEngines notes on diff each declared database whose engine or comment
// is not the one the database in current has. Ptah creates a database with both
// and changes neither: the server alters the settings of a few engines only,
// and no statement gives a database another engine, so the database is left as
// it is and the note says so. Only a dialect whose descriptor says a database
// has an engine is compared; on ClickHouse, which is that dialect, a database
// is what the model calls a schema.
//
// An engine the declaration leaves out is the server's to choose. Two engines
// are one where their tokens are, and an argument the server hides in its
// catalog, such as a password, is not compared.
func DatabaseEngines(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, dialect string, semantics identifier.Semantics) {
	described, _ := platform.Lookup(dialect)
	if !described.Grammar.Statements.DatabaseEngine {
		return
	}
	databases := slices.Clone(current.Schemas)
	if current.ConnectedSchema != nil {
		databases = append(databases, *current.ConnectedSchema)
	}
	for _, declared := range desired.Schemas {
		index := slices.IndexFunc(databases, func(held catalog.Schema) bool { return held.Name == declared.Name })
		if index < 0 {
			continue
		}
		held := databases[index]
		engine := cmp.Or(held.Engine, defaultDatabaseEngine)
		if declared.Engine != "" && !sameDatabaseEngine(declared.Engine, engine) {
			diff.UnmanagedFeatures = append(diff.UnmanagedFeatures, keptDatabase(semantics, held.Name,
				fmt.Sprintf("the engine %s is kept, and the schema declares %s; no plan changes the engine of a database", engine, otherEngine(declared.Engine, engine))))
		}
		if declared.Comment != "" && declared.Comment != held.Comment {
			diff.UnmanagedFeatures = append(diff.UnmanagedFeatures, keptDatabase(semantics, held.Name,
				"the comment is kept, and the schema declares another; no plan changes the comment of a database"))
		}
	}
}

func keptDatabase(semantics identifier.Semantics, name, reason string) schemaext.UnmanagedObject {
	return schemaext.UnmanagedObject{
		Subject: objectidentity.ID{Kind: objectidentity.KindSchema, Name: objectidentity.Part{Source: name, Normalized: semantics.TableIdentityKey(name)}},
		Label:   "database", Reason: reason,
	}
}

// otherEngine names the engine a declaration asks for without its arguments,
// which may hold a password.
func otherEngine(declared, held string) string {
	name := chengine.Name(declared)
	if name == chengine.Name(held) {
		return name + " with other arguments"
	}
	return name
}

// sameDatabaseEngine reports whether two engines are one: the same tokens, but
// for a string the server hides in held.
func sameDatabaseEngine(declared, held string) bool {
	return slices.EqualFunc(withoutEmptyArguments(declared), withoutEmptyArguments(held), func(a, b lexer.Token) bool {
		return a.Value == b.Value || b.Value == "'"+chsecret.Hidden+"'" && a.Type == lexer.TokenString
	})
}

// withoutEmptyArguments are the tokens of engine; `Atomic()` is `Atomic`.
func withoutEmptyArguments(engine string) []lexer.Token {
	tokens := chengine.Tokens(engine)
	if len(tokens) == 3 && tokens[1].Value == "(" && tokens[2].Value == ")" {
		return tokens[:1]
	}
	return tokens
}
