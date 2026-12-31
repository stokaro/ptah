package atlasfilter_test

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/sqlschema"
)

// bothSidesNames are the two names each kind has below, behind a letter of its
// own: one that holds a dot and needs quotes in a statement, and a plain one.
var bothSidesNames = []string{".a", "a"}

// bothSidesTypes are the owner's types with the letter of their names.
var bothSidesTypes = map[string]schemaext.Kind{"d": pgtype.DomainKind, "o": pgtype.CompositeKind, "n": pgtype.RangeKind}

// bothSidesLive is a read that holds every object kind a selector names, in one
// schema and under every name of bothSidesNames. schema is what the read writes:
// it leaves the schema of the connection out.
func bothSidesLive(schema string) *catalog.Database {
	db := &catalog.Database{Tables: []catalog.Table{{Schema: schema, Name: "host", Type: "TABLE", Columns: []catalog.Column{{Name: "id"}}}}}
	check := "true"
	var owned []schemaext.Object
	for _, suffix := range bothSidesNames {
		table := "t" + suffix
		db.Tables = append(db.Tables, catalog.Table{Schema: schema, Name: table, Type: "TABLE",
			Columns: []catalog.Column{{Name: "id"}, {Name: "c.a"}, {Name: "ca"}}})
		db.Views = append(db.Views, catalog.View{Schema: schema, Name: "v" + suffix})
		db.MatViews = append(db.MatViews, catalog.MaterializedView{Schema: schema, Name: "m" + suffix})
		db.Functions = append(db.Functions, catalog.Function{Schema: schema, Name: "f" + suffix},
			catalog.Function{Schema: schema, Name: "r" + suffix, Kind: "PROCEDURE"})
		db.Enums = append(db.Enums, catalog.Enum{Schema: schema, Name: "e" + suffix})
		db.Sequences = append(db.Sequences, catalog.Sequence{Schema: schema, Name: "s" + suffix})
		db.RLSPolicies = append(db.RLSPolicies, catalog.RLSPolicy{Table: catalog.QualifyTableName(schema, table), Name: "q" + suffix})
		db.Roles = append(db.Roles, catalog.Role{Name: "l" + suffix})
		db.Grants = append(db.Grants,
			catalog.Grant{Role: "l" + suffix, ObjectType: "TABLE", Schema: schema, ObjectName: "host"},
			catalog.Grant{Role: "reader", ObjectType: "TABLE", Schema: schema, ObjectName: table},
			catalog.Grant{Role: "reader", ObjectType: "SEQUENCE", Schema: schema, ObjectName: "s" + suffix},
			catalog.Grant{Role: "reader", ObjectType: "FUNCTION", Schema: schema, ObjectName: "f" + suffix})
		db.Constraints = append(db.Constraints, catalog.Constraint{Schema: schema, TableName: "host", Name: "z" + suffix, Type: "FOREIGN KEY",
			ColumnName: "id", ForeignSchema: schema, ForeignTable: &table, ForeignColumns: []string{"id"}})
		for letter, kind := range bothSidesTypes {
			owned = append(owned, schemaext.Object{Ref: pgtype.Ref(kind, schema, letter+suffix), Value: bothSidesObserved[letter]})
		}
		owned = append(owned, must.Must(pgextension.ObservedObject(pgextension.Ref("x"+suffix), pgextension.ObservedExtension{Schema: schema})))
		for _, child := range bothSidesNames {
			db.Indexes = append(db.Indexes, catalog.Index{Schema: schema, TableName: table, Name: "i" + child, Columns: []string{"id"}})
			db.Triggers = append(db.Triggers, catalog.Trigger{Schema: schema, Table: table, Name: "g" + child})
			db.Constraints = append(db.Constraints, catalog.Constraint{Schema: schema, TableName: table, Name: "k" + child, Type: "CHECK",
				CheckClause: &check})
			owned = append(owned, must.Must(pgpolicy.ObservedPolicyObject(pgpolicy.PolicyRef(schema, table, "p"+child), pgpolicy.ObservedPolicy{
				Command: pgpolicy.CommandSelect, Composition: pgpolicy.Permissive, Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}},
			})))
		}
	}
	db.FeatureObjects = must.Must(schemaext.NewObjects(owned...))
	return db
}

var bothSidesObserved = map[string]schemaext.Value{
	"d": &pgtype.ObservedDomain{BaseType: "integer"},
	"o": &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}}},
	"n": &pgtype.ObservedRange{Subtype: "integer"},
}

var bothSidesDesired = map[string]schemaext.Value{
	"d": &pgtype.DesiredDomain{BaseType: "integer"},
	"o": &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}}},
	"n": &pgtype.DesiredRange{Subtype: "integer"},
}

// bothSidesDeclared is the same state as a source declares it. schema is empty
// for objects written without one, and enum gives the schema and the name of an
// enum, which the sources write in more than one way.
func bothSidesDeclared(schema string, enum func(name string) schemamodel.Enum) *schemamodel.Database {
	written := func(name string) string { return schemamodel.QualifyTableName(schema, name) }
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Host", Schema: schema, Name: "host"}},
		Fields: []schemamodel.Field{{StructName: "Host", Name: "id", Type: "INT"}},
	}
	var owned []schemaext.Object
	for _, suffix := range bothSidesNames {
		table, structName := "t"+suffix, "T"+suffix
		db.Tables = append(db.Tables, schemamodel.Table{StructName: structName, Schema: schema, Name: table})
		for _, column := range []string{"id", "c.a", "ca"} {
			db.Fields = append(db.Fields, schemamodel.Field{StructName: structName, Name: column, Type: "INT"})
		}
		db.Views = append(db.Views, schemamodel.View{Name: written("v" + suffix)})
		db.MaterializedViews = append(db.MaterializedViews, schemamodel.MaterializedView{Name: written("m" + suffix)})
		db.Functions = append(db.Functions, schemamodel.Function{Name: written("f" + suffix)},
			schemamodel.Function{Name: written("r" + suffix), Kind: "PROCEDURE"})
		db.Enums = append(db.Enums, enum("e"+suffix))
		db.Sequences = append(db.Sequences, schemamodel.Sequence{Schema: schema, Name: "s" + suffix})
		db.RLSPolicies = append(db.RLSPolicies, schemamodel.RLSPolicy{Table: written(table), Name: "q" + suffix})
		db.Roles = append(db.Roles, schemamodel.Role{Name: "l" + suffix})
		db.Grants = append(db.Grants,
			schemamodel.Grant{Role: "l" + suffix, OnTable: written("host")},
			schemamodel.Grant{Role: "reader", OnTable: written(table)},
			schemamodel.Grant{Role: "reader", OnSequence: written("s" + suffix)},
			schemamodel.Grant{Role: "reader", OnRoutine: written("f" + suffix), RoutineKind: "FUNCTION"})
		db.Constraints = append(db.Constraints, schemamodel.Constraint{StructName: "Host", Name: "z" + suffix, Type: "FOREIGN KEY",
			Columns: []string{"id"}, ForeignTable: written(table), ForeignColumns: []string{"id"}})
		for letter, kind := range bothSidesTypes {
			owned = append(owned, schemaext.Object{Ref: pgtype.Ref(kind, schema, letter+suffix), Value: bothSidesDesired[letter]})
		}
		owned = append(owned, must.Must(pgextension.DesiredObject(pgextension.Ref("x"+suffix), pgextension.DesiredExtension{Schema: schema})))
		for _, child := range bothSidesNames {
			db.Indexes = append(db.Indexes, schemamodel.Index{StructName: structName, Name: "i" + child, Fields: []string{"id"}})
			db.Triggers = append(db.Triggers, schemamodel.Trigger{Table: written(table), Name: "g" + child})
			db.Constraints = append(db.Constraints, schemamodel.Constraint{StructName: structName, Name: "k" + child, Type: "CHECK", CheckExpression: "true"})
			owned = append(owned, must.Must(pgpolicy.DesiredPolicyObject(pgpolicy.PolicyRef(schema, table, "p"+child),
				pgpolicy.DesiredPolicy{Command: pgpolicy.CommandSelect})))
		}
	}
	db.FeatureObjects = must.Must(schemaext.NewObjects(owned...))
	return db
}

// ownerObjectNames names the owners' objects of a state without their schemas, which
// the two sides write differently.
func ownerObjectNames(refs []objectidentity.ID) []string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, string(ref.Kind)+" "+ref.Parent.Source+"/"+ref.Name.Source)
	}
	return names
}

// liveObjects and declaredObjects name every object of a state, by its kind and
// its stored name.
func liveObjects(db *catalog.Database) []string {
	names := ownerObjectNames(db.FeatureObjects.Refs())
	for _, table := range db.Tables {
		names = append(names, "table "+table.Name)
		for _, column := range table.Columns {
			names = append(names, "column "+table.Name+"/"+column.Name)
		}
	}
	for _, view := range db.Views {
		names = append(names, "view "+view.Name)
	}
	for _, view := range db.MatViews {
		names = append(names, "materialized view "+view.Name)
	}
	for _, function := range db.Functions {
		names = append(names, "function "+function.Name)
	}
	for _, enum := range db.Enums {
		names = append(names, "enum "+enum.Name)
	}
	for _, sequence := range db.Sequences {
		names = append(names, "sequence "+sequence.Name)
	}
	for _, role := range db.Roles {
		names = append(names, "role "+role.Name)
	}
	for _, grant := range db.Grants {
		names = append(names, "grant "+grant.Role+"/"+grant.ObjectName)
	}
	for _, index := range db.Indexes {
		names = append(names, "index "+index.TableName+"/"+index.Name)
	}
	for _, trigger := range db.Triggers {
		names = append(names, "trigger "+trigger.Table+"/"+trigger.Name)
	}
	for _, policy := range db.RLSPolicies {
		names = append(names, "row policy "+policy.Name)
	}
	for _, constraint := range db.Constraints {
		names = append(names, "constraint "+constraint.TableName+"/"+constraint.Name)
	}
	slices.Sort(names)
	return names
}

func declaredObjects(db *schemamodel.Database, stored func(written string) string) []string {
	names := ownerObjectNames(db.FeatureObjects.Refs())
	tables := map[string]string{"Host": "host", "T.a": "t.a", "Ta": "ta"}
	for _, table := range db.Tables {
		names = append(names, "table "+table.Name)
	}
	for _, field := range db.Fields {
		names = append(names, "column "+tables[field.StructName]+"/"+field.Name)
	}
	for _, view := range db.Views {
		names = append(names, "view "+stored(view.Name))
	}
	for _, view := range db.MaterializedViews {
		names = append(names, "materialized view "+stored(view.Name))
	}
	for _, function := range db.Functions {
		names = append(names, "function "+stored(function.Name))
	}
	for _, enum := range db.Enums {
		names = append(names, "enum "+stored(enum.Name))
	}
	for _, sequence := range db.Sequences {
		names = append(names, "sequence "+sequence.Name)
	}
	for _, role := range db.Roles {
		names = append(names, "role "+role.Name)
	}
	for _, grant := range db.Grants {
		names = append(names, "grant "+grant.Role+"/"+stored(grant.OnTable+grant.OnSequence+grant.OnRoutine))
	}
	for _, index := range db.Indexes {
		names = append(names, "index "+tables[index.StructName]+"/"+index.Name)
	}
	for _, trigger := range db.Triggers {
		names = append(names, "trigger "+stored(trigger.Table)+"/"+trigger.Name)
	}
	for _, policy := range db.RLSPolicies {
		names = append(names, "row policy "+policy.Name)
	}
	for _, constraint := range db.Constraints {
		names = append(names, "constraint "+tables[constraint.StructName]+"/"+constraint.Name)
	}
	slices.Sort(names)
	return names
}

// bothSidesSelectors are the spellings a selector can name each kind by.
func bothSidesSelectors() []string {
	selectors := []string{"*", `"*"`, "*.*", `"*"."*"`, "public.*", `public."*"`, "a", "*.a", `"*.a"`, `"*.*"`, "?a", "??a", `"[a-z]*"`,
		"*[type=grant]", "public.*[type=grant]", "reader.*[type=grant]", "host.*", "*[type=table]", `"*.a"[type=function|view]`}
	for _, letter := range []string{"t", "c", "v", "m", "f", "r", "e", "s", "l", "d", "o", "n", "x", "i", "g", "k", "p", "q", "z"} {
		dotted, plain := letter+".a", letter+"a"
		selectors = append(selectors, letter+"*", `"`+letter+`*"`, letter+".*", `"`+letter+`.*"`, letter+"?a", dotted, `"`+dotted+`"`, plain, `"`+plain+`"`, letter,
			"*."+letter+"*", `*."`+letter+`*"`, `*."`+dotted+`"`, "public."+letter+"*", `public."`+letter+`*"`, `public."`+dotted+`"`, "public."+plain,
			`"t.a"."`+dotted+`"`, `"t.a".`+letter+"*", "ta."+letter+"*", `ta."`+dotted+`"`, "ta."+plain, `"t*".`+letter+"*",
			letter+"*[type=table|view|function|enum|sequence|role]", `"`+dotted+`"[type=enum|materialized_view|domain|composite|range|extension|grant]`)
	}
	return selectors
}

// bothSidesStored returns the stored name of what bothSidesDeclared writes behind
// schema or without one.
func bothSidesStored(schema string) func(written string) string {
	names := map[string]string{schemamodel.QualifyTableName(schema, "host"): "host"}
	for _, letter := range []string{"t", "v", "m", "f", "r", "e", "s"} {
		for _, suffix := range bothSidesNames {
			name := letter + suffix
			names[name], names["public."+name], names[schemamodel.QualifyTableName(schema, name)] = name, name, name
		}
	}
	return func(written string) string { return names[written] }
}

// A selector has to leave an object out of the read and out of the declaration,
// or out of neither. Where it leaves out the read's object alone, the plan
// creates what the database holds, and where it leaves out the declared one
// alone, the plan drops it.
func TestExclude_LeavesAnObjectOutOfBothSides(t *testing.T) {
	inSchema := func(schema string) func(string) schemamodel.Enum {
		return func(name string) schemamodel.Enum { return schemamodel.Enum{Schema: schema, Name: name} }
	}
	declarations := []struct {
		name, schema string
		enum         func(string) schemamodel.Enum
	}{
		{name: "without a schema", enum: inSchema("")},
		{name: "with a quoted enum name", enum: func(name string) schemamodel.Enum {
			return schemamodel.Enum{Name: schemamodel.QualifyTableName("", name)}
		}},
		{name: "with the schema", schema: "public", enum: inSchema("public")},
		{name: "with the schema in the name of an enum", schema: "public", enum: func(name string) schemamodel.Enum {
			return schemamodel.Enum{Name: "public." + name}
		}},
	}
	scopes := []struct {
		name  string
		realm bool
	}{{name: "bound"}, {name: "every schema", realm: true}}
	for _, scope := range scopes {
		for _, readSchema := range []string{"", "public"} {
			for _, declaration := range declarations {
				t.Run(scope.name+"/read with schema "+readSchema+"/declared "+declaration.name, func(t *testing.T) {
					t.Parallel()
					c := qt.New(t)
					live := bothSidesLive(readSchema)
					declared := bothSidesDeclared(declaration.schema, declaration.enum)
					storedName := bothSidesStored(declaration.schema)
					every := liveObjects(live)
					c.Assert(declaredObjects(declared, storedName), qt.DeepEquals, every)
					leftOut := 0
					for _, selector := range bothSidesSelectors() {
						asked := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{selector}, DefaultSchema: "public",
							RealmRelativePatterns: scope.realm, Dialect: "postgres", LiveKeys: atlasfilter.KeysOf(live)}

						keptLive, _, liveErr := atlasfilter.ExcludeDatabaseScopeReport(live, asked)
						keptDeclared, _, declaredErr := atlasfilter.ExcludeGeneratedScopeReport(declared, asked)

						c.Assert(liveErr, qt.IsNil, qt.Commentf("%s", selector))
						c.Assert(declaredErr, qt.IsNil, qt.Commentf("%s", selector))
						kept := liveObjects(keptLive)
						c.Check(declaredObjects(keptDeclared, storedName), qt.DeepEquals, kept, qt.Commentf("%s", selector))
						leftOut += len(every) - len(kept)
					}
					c.Assert(leftOut > 1000, qt.IsTrue, qt.Commentf("%d", leftOut))
				})
			}
		}
	}
}

// An inclusion has to keep an object of the read and of the declaration, or
// neither. Where it keeps the read's object alone, the plan drops it. The table
// host is selected beside each selector, so no selection is empty.
func TestInclude_KeepsAnObjectOnBothSides(t *testing.T) {
	selectors := []string{"*", "*.*", "public.*", "a", "?a", "??a", "*[type=view|materialized_view|function]", "public.*[type=view]"}
	for _, letter := range []string{"t", "v", "m", "f", "r", "s"} {
		dotted, plain := letter+".a", letter+"a"
		selectors = append(selectors, letter+"*", letter+".*", letter+"?a", dotted, `"`+dotted+`"`, plain, letter, "*."+letter+"*",
			`*."`+dotted+`"`, "public."+letter+"*", `public."`+dotted+`"`, "public."+plain, letter+"*[type=table|view|function|sequence]")
	}
	for _, realm := range []bool{false, true} {
		for _, readSchema := range []string{"", "public"} {
			for _, schema := range []string{"", "public"} {
				t.Run(fmt.Sprintf("every schema %t/read with schema %s/declared with schema %s", realm, readSchema, schema), func(t *testing.T) {
					t.Parallel()
					c := qt.New(t)
					live := bothSidesLive(readSchema)
					declared := bothSidesDeclared(schema, func(name string) schemamodel.Enum { return schemamodel.Enum{Name: name} })
					live.Enums, declared.Enums = nil, nil
					live.Constraints, declared.Constraints = nil, nil
					every := liveObjects(live)
					c.Assert(declaredObjects(declared, bothSidesStored(schema)), qt.DeepEquals, every)
					leftOut := 0
					for _, selector := range selectors {
						scope := atlasfilter.Scope{Selections: ownerSelections(), Include: []string{"host", selector}, DefaultSchema: "public",
							RealmRelativePatterns: realm, Dialect: "postgres", LiveKeys: atlasfilter.KeysOf(live)}

						keptLive, liveErr := atlasfilter.ScopeDatabase(live, scope)
						keptDeclared, declaredErr := atlasfilter.ScopeGenerated(declared, scope)

						c.Assert(liveErr, qt.IsNil, qt.Commentf("%s", selector))
						c.Assert(declaredErr, qt.IsNil, qt.Commentf("%s", selector))
						kept := liveObjects(keptLive)
						c.Check(declaredObjects(keptDeclared, bothSidesStored(schema)), qt.DeepEquals, kept, qt.Commentf("%s", selector))
						leftOut += len(every) - len(kept)
					}
					c.Assert(leftOut > 1000, qt.IsTrue, qt.Commentf("%d", leftOut))
				})
			}
		}
	}
}

// The type mood of the schema app and the type "app.mood" of the default schema
// are one text in a SQL file. The declaration is the type the database holds,
// and the first of the two where it holds both, as the comparison reads it.
func TestExclude_DeclaredEnumIsTheTypeTheDatabaseHolds(t *testing.T) {
	qualified, dotted := catalog.Enum{Schema: "app", Name: "mood"}, catalog.Enum{Name: "app.mood"}
	tests := []struct {
		name, selector string
		held           []catalog.Enum
		live, declared int
	}{
		{name: "a type of another schema by its name", selector: "mood", held: []catalog.Enum{qualified}},
		{name: "a type of another schema by the other reading", selector: `"app.mood"`, held: []catalog.Enum{qualified}, live: 1, declared: 1},
		{name: "a type with a dot by its name", selector: `"app.mood"`, held: []catalog.Enum{dotted}},
		{name: "a type with a dot by the other reading", selector: "mood", held: []catalog.Enum{dotted}, live: 1, declared: 1},
		{name: "both types, by the name of the first", selector: "mood", held: []catalog.Enum{dotted, qualified}, live: 1},
		{name: "both types, by the name of the second", selector: `"app.mood"`, held: []catalog.Enum{dotted, qualified}, live: 1, declared: 1},
		{name: "a type with a dot in another schema", selector: "other", held: []catalog.Enum{{Schema: "other", Name: "app.mood"}}, declared: 1},
		{name: "no type", selector: "mood"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live := &catalog.Database{Enums: test.held}
			declared := &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "app.mood"}}}
			scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{test.selector}, DefaultSchema: "public",
				Dialect: "postgres", LiveKeys: atlasfilter.KeysOf(live)}

			keptLive, _, liveErr := atlasfilter.ExcludeDatabaseScopeReport(live, scope)
			keptDeclared, _, declaredErr := atlasfilter.ExcludeGeneratedScopeReport(declared, scope)

			c.Assert(liveErr, qt.IsNil)
			c.Assert(declaredErr, qt.IsNil)
			c.Assert(keptLive.Enums, qt.HasLen, test.live)
			c.Assert(keptDeclared.Enums, qt.HasLen, test.declared)
		})
	}
}

// oracleLiveNames and oracleDeclaredNames name what a state of the test below
// holds by the stored names. Only the name V is written bare there.
func oracleLiveNames(db *catalog.Database) []string {
	names := make([]string, 0)
	for _, table := range db.Tables {
		names = append(names, "table "+table.Name)
		for _, column := range table.Columns {
			names = append(names, "column "+column.Name)
		}
	}
	for _, view := range db.Views {
		names = append(names, "view "+view.Name)
	}
	for _, sequence := range db.Sequences {
		names = append(names, "sequence "+sequence.Name)
	}
	slices.Sort(names)
	return names
}

func oracleDeclaredNames(db *schemamodel.Database) []string {
	bare := map[string]string{"v": "V"}
	unwritten := strings.NewReplacer(`"`, "", "app.", "", "APP.", "")
	stored := func(written string) string {
		name := unwritten.Replace(written)
		return cmp.Or(bare[name], name)
	}
	names := make([]string, 0)
	for _, table := range db.Tables {
		names = append(names, "table "+stored(table.Name))
	}
	for _, field := range db.Fields {
		names = append(names, "column "+stored(field.Name))
	}
	for _, view := range db.Views {
		names = append(names, "view "+stored(view.Name))
	}
	for _, sequence := range db.Sequences {
		names = append(names, "sequence "+stored(sequence.Name))
	}
	slices.Sort(names)
	return names
}

// Oracle stores a bare name in capitals and a quoted one as it is written. The
// declared side is a SQL file and the read written back as a declaration, and
// the two spell the names in different ways.
func TestExclude_LeavesAnObjectOutOfBothSides_FoldedNames(t *testing.T) {
	stored := map[string]string{"V": "v", "v.a": `"v.a"`, "vb": `"vb"`}
	live := func(schema string) *catalog.Database {
		db := &catalog.Database{StoredNames: true}
		for name := range stored {
			db.Tables = append(db.Tables, catalog.Table{Schema: schema, Name: "T" + name, Columns: []catalog.Column{{Name: name}}})
			db.Views = append(db.Views, catalog.View{Schema: schema, Name: name})
			db.Sequences = append(db.Sequences, catalog.Sequence{Schema: schema, Name: "S" + name})
		}
		return db
	}
	fromSQL := func(prefix string) func(*qt.C) *schemamodel.Database {
		return func(c *qt.C) *schemamodel.Database {
			script := ""
			for name, written := range stored {
				quoted := `"T` + name + `"`
				script += "CREATE TABLE " + prefix + quoted + " (" + written + " NUMBER);\n" +
					"CREATE VIEW " + prefix + written + " AS SELECT 1 AS x FROM dual;\n" +
					"CREATE SEQUENCE " + prefix + `"S` + name + "\";\n"
			}
			db, _, err := sqlschema.Read([]byte(script), "oracle")
			c.Assert(err, qt.IsNil)
			return &db
		}
	}
	converted := func(schema string) func(*qt.C) *schemamodel.Database {
		return func(c *qt.C) *schemamodel.Database {
			db, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), live(schema), "oracle", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			return db
		}
	}
	byHand := func(*qt.C) *schemamodel.Database {
		db := &schemamodel.Database{}
		for name, written := range stored {
			db.Tables = append(db.Tables, schemamodel.Table{StructName: name, Schema: "APP", Name: `"T` + name + `"`})
			db.Fields = append(db.Fields, schemamodel.Field{StructName: name, Name: written, Type: "NUMBER"})
			db.Views = append(db.Views, schemamodel.View{Name: "APP." + written})
			db.Sequences = append(db.Sequences, schemamodel.Sequence{Schema: "APP", Name: `"S` + name + `"`})
		}
		return db
	}
	declarations := []struct {
		name  string
		build func(*qt.C) *schemamodel.Database
	}{
		{name: "by hand as a statement writes it", build: byHand},
		{name: "in SQL without a schema", build: fromSQL("")},
		{name: "in SQL with a bare schema", build: fromSQL("app.")},
		{name: "in SQL with a quoted schema", build: fromSQL(`"APP".`)},
		{name: "as the read without a schema", build: converted("")},
		{name: "as the read with its schema", build: converted("APP")},
	}
	selectors := []string{"V", "v", "v*", `"v*"`, `"v.a"`, "v.a", "vb", `"vb"`, "APP.v*", "APP.V", `APP."v.a"`, "APP.*", "*.v*", "V*", `"*.a"`,
		"TV", "T*", "Tv*", `"Tv.a"`, "Tvb", "APP.Tv*", `"T*"`, "TV.V", `"Tv.a"."v.a"`, "Tvb.vb", "T*.v*", "SV", "Sv*", `"Sv.a"`, "APP.Sv*", "Svb"}
	for _, readSchema := range []string{"", "APP"} {
		for _, declaration := range declarations {
			t.Run("read with schema "+readSchema+"/declared "+declaration.name, func(t *testing.T) {
				c := qt.New(t)
				read, declared := live(readSchema), declaration.build(c)
				for _, selector := range selectors {
					scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{selector}, DefaultSchema: "APP",
						RealmRelativePatterns: true, Dialect: "oracle", LiveKeys: atlasfilter.KeysOf(read)}

					keptLive, _, liveErr := atlasfilter.ExcludeDatabaseScopeReport(read, scope)
					keptDeclared, _, declaredErr := atlasfilter.ExcludeGeneratedScopeReport(declared, scope)

					c.Assert(liveErr, qt.IsNil)
					c.Assert(declaredErr, qt.IsNil)
					c.Check(oracleDeclaredNames(keptDeclared), qt.DeepEquals, oracleLiveNames(keptLive), qt.Commentf("%s", selector))
				}
			})
		}
	}
}
