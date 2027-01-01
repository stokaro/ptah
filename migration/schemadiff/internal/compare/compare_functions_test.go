package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

func TestFunctionDefinitions_DetectsBodyChange(t *testing.T) {
	c := qt.New(t)

	gen := schemamodel.Function{
		Name:       "set_tenant_context",
		Parameters: "tenant_id_param text",
		Returns:    "void",
		Language:   "plpgsql",
		Security:   "DEFINER",
		Volatility: "VOLATILE",
		Body:       "BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, true); END;",
	}
	db := catalog.Function{
		Name:       "set_tenant_context",
		Parameters: "tenant_id_param text",
		Returns:    "void",
		Language:   "plpgsql",
		Security:   "DEFINER",
		Volatility: "VOLATILE",
		Body:       "BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, false); END;",
	}

	diff := on(c, platform.Postgres).function(c, gen, db)

	c.Assert(diff.FunctionName, qt.Equals, "set_tenant_context")
	c.Assert(diff.Changes, qt.HasLen, 1)
	c.Assert(diff.Changes["body"], qt.Contains, "false")
	c.Assert(diff.Changes["body"], qt.Contains, "true")
}

func TestFunctionDefinitions_DetectsSecurityVolatilityLanguageChanges(t *testing.T) {
	c := qt.New(t)

	gen := schemamodel.Function{
		Name:       "f",
		Returns:    "integer",
		Language:   "sql",
		Security:   "INVOKER",
		Volatility: "IMMUTABLE",
		Body:       "SELECT 1;",
	}
	db := catalog.Function{
		Name:       "f",
		Returns:    "integer",
		Language:   "plpgsql",
		Security:   "DEFINER",
		Volatility: "STABLE",
		Body:       "SELECT 1;",
	}

	diff := on(c, platform.Postgres).function(c, gen, db)

	c.Assert(diff.Changes["language"], qt.Equals, "plpgsql -> sql")
	c.Assert(diff.Changes["security"], qt.Equals, "DEFINER -> INVOKER")
	c.Assert(diff.Changes["volatility"], qt.Equals, "STABLE -> IMMUTABLE")
	_, hasBody := diff.Changes["body"]
	c.Assert(hasBody, qt.IsFalse)
}

func TestFunctionDefinitions_NoChangeWhenIdentical(t *testing.T) {
	c := qt.New(t)

	fn := struct {
		gen schemamodel.Function
		db  catalog.Function
	}{
		gen: schemamodel.Function{
			Name: "f", Returns: "void", Language: "plpgsql",
			Security: "INVOKER", Volatility: "VOLATILE", Body: "BEGIN END;",
		},
		db: catalog.Function{
			Name: "f", Returns: "void", Language: "plpgsql",
			Security: "INVOKER", Volatility: "VOLATILE", Body: "BEGIN END;",
		},
	}

	diff := on(c, platform.Postgres).function(c, fn.gen, fn.db)
	c.Assert(diff.Changes, qt.HasLen, 0)
}

// TestFunctionsWithSemantics_EmptyAnnotationDefaultsMatchPostgresDefaults
// pins an annotation that omits the language, the security mode and the
// volatility against the routine PostgreSQL reports for it: plpgsql, INVOKER
// and VOLATILE. The model fills in the volatility, and the target's rules give
// the comparison the other two, so no spurious diff is reported.
func TestFunctionsWithSemantics_EmptyAnnotationDefaultsMatchPostgresDefaults(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}

	compare.FunctionsWithSemantics(
		&schemamodel.Database{Functions: []schemamodel.Function{{
			Name: "f", Returns: "integer", Body: "BEGIN RETURN 1; END;",
		}}},
		&catalog.Database{Functions: []catalog.Function{{
			Schema: "public", Name: "f", Returns: "integer", Language: "plpgsql",
			Security: "INVOKER", Volatility: "VOLATILE", Body: "BEGIN RETURN 1; END;",
		}}},
		diff, platform.Postgres, identifier.ForDialect(platform.Postgres), nil,
		schemacomparison.RoutineDefaults{Language: "plpgsql", Security: "INVOKER"},
		capability.Capabilities{},
	)

	c.Assert(diff.FunctionsModified, qt.HasLen, 0)
	c.Assert(diff.FunctionsAdded, qt.HasLen, 0)
}

func TestFunctionDefinitions_LowercaseAnnotationDoesNotDiff(t *testing.T) {
	cases := []struct {
		name string
		gen  schemamodel.Function
	}{
		{
			name: "lowercase security/volatility",
			gen: schemamodel.Function{
				Name: "f", Returns: "void", Language: "plpgsql",
				Security: "definer", Volatility: "stable", Body: "BEGIN END;",
			},
		},
		{
			name: "mixed-case security/volatility",
			gen: schemamodel.Function{
				Name: "f", Returns: "void", Language: "plpgsql",
				Security: "Definer", Volatility: "Stable", Body: "BEGIN END;",
			},
		},
		{
			name: "uppercase language",
			gen: schemamodel.Function{
				Name: "f", Returns: "void", Language: "PLPGSQL",
				Security: "DEFINER", Volatility: "STABLE", Body: "BEGIN END;",
			},
		},
	}
	db := catalog.Function{
		Name: "f", Returns: "void", Language: "plpgsql",
		Security: "DEFINER", Volatility: "STABLE", Body: "BEGIN END;",
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			diff := on(c, platform.Postgres).function(c, tc.gen, db)
			c.Assert(diff.Changes, qt.HasLen, 0,
				qt.Commentf("normalization should produce a clean diff; got: %v", diff.Changes))
		})
	}
}

// TestFunctionDefinitions_ExplicitNonDefaultLanguage covers the pre-iteration-1
// case that was overwritten when the empty-language default was introduced: a
// function annotation that legitimately uses LANGUAGE sql (a pure-SQL helper,
// not plpgsql) must still produce a clean diff when both sides agree.
func TestFunctionDefinitions_ExplicitNonDefaultLanguage(t *testing.T) {
	c := qt.New(t)

	gen := schemamodel.Function{
		Name:     "f",
		Returns:  "INTEGER",
		Language: "sql",
		Security: "INVOKER",
		Body:     "SELECT 1;",
	}
	db := catalog.Function{
		Name:       "f",
		Returns:    "integer",
		Language:   "sql",
		Security:   "INVOKER",
		Volatility: "VOLATILE",
		Body:       "SELECT 1;",
	}

	diff := on(c, platform.Postgres).function(c, gen, db)
	c.Assert(diff.Changes, qt.HasLen, 0)
}

func TestFunctions_PopulatesModifiedList(t *testing.T) {
	c := qt.New(t)

	gen := &schemamodel.Database{
		Functions: []schemamodel.Function{
			{
				Name:       "f",
				Returns:    "void",
				Language:   "plpgsql",
				Security:   "INVOKER",
				Volatility: "VOLATILE",
				Body:       "BEGIN PERFORM 1; END;",
			},
		},
	}
	db := &catalog.Database{
		Functions: []catalog.Function{
			{
				Name:       "f",
				Returns:    "void",
				Language:   "plpgsql",
				Security:   "INVOKER",
				Volatility: "VOLATILE",
				Body:       "BEGIN PERFORM 2; END;",
			},
		},
	}

	diff := &difftypes.SchemaDiff{}
	on(c, platform.Postgres).functions(gen, db, diff)

	c.Assert(diff.FunctionsAdded, qt.HasLen, 0)
	c.Assert(diff.FunctionsRemoved, qt.HasLen, 0)
	c.Assert(diff.FunctionsModified, qt.HasLen, 1)
	c.Assert(diff.FunctionsModified[0].FunctionName, qt.Equals, "f")
	c.Assert(diff.FunctionsModified[0].Changes["body"], qt.Not(qt.Equals), "")
}

// TestFunctions_FoldsOnlyTheRoutineHalfOfAQualifiedName pins the
// SCOPE of routine case folding, which matters as much as the rule itself.
//
// Stored-routine names are case-insensitive on MySQL and MariaDB. Schema names
// are not: they follow lower_case_table_names, which is 0 on both pinned
// images, and the identifier semantics already describe them as exact. Folding
// the whole `Sales.Foo` applied the routine rule to the database name too,
// while the database side folded only Function.Name and left Schema alone --
// so the two identities disagreed about the schema component, an unchanged
// function was reported as BOTH added and removed, and applying the plan tried
// to create a function that was already there.
//
// The last row is the control: a genuinely different SCHEMA must still be a
// different function, or the fix would have replaced one collision with
// another.
func TestFunctions_FoldsOnlyTheRoutineHalfOfAQualifiedName(t *testing.T) {
	function := func(name string) schemamodel.Function {
		return schemamodel.Function{
			Name: name, Returns: "int", Language: "sql",
			Security: "INVOKER", Volatility: "IMMUTABLE", Body: "RETURN 1",
		}
	}
	dbFunction := func(schema, name string) catalog.Function {
		return catalog.Function{
			Schema: schema, Name: name, Returns: "int", Language: "sql",
			Security: "INVOKER", Volatility: "IMMUTABLE", Body: "RETURN 1",
		}
	}

	tests := []struct {
		name string
		// wantUnmatched is 0 when the two spellings are one routine, and 1 when
		// they are two objects (one added, one removed).
		wantUnmatched int
		desired       string
		dbSchema      string
		dbName        string
	}{
		{
			name: "routine case differs, schema matches", wantUnmatched: 0,
			desired: "Sales.Foo", dbSchema: "Sales", dbName: "foo",
		},
		{
			name: "routine case differs the other way", wantUnmatched: 0,
			desired: "Sales.foo", dbSchema: "Sales", dbName: "Foo",
		},
		{
			name: "both halves already agree", wantUnmatched: 0,
			desired: "Sales.foo", dbSchema: "Sales", dbName: "foo",
		},
		{
			// Control: the schema is NOT folded, so these are two objects.
			name: "schema case differs", wantUnmatched: 1,
			desired: "sales.foo", dbSchema: "Sales", dbName: "foo",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			gen := &schemamodel.Database{Functions: []schemamodel.Function{function(test.desired)}}
			db := &catalog.Database{
				Functions: []catalog.Function{dbFunction(test.dbSchema, test.dbName)},
			}

			diff := &difftypes.SchemaDiff{}
			on(c, "mysql").functions(gen, db, diff)

			c.Check(diff.FunctionsAdded, qt.HasLen, test.wantUnmatched)
			c.Check(diff.FunctionsRemoved, qt.HasLen, test.wantUnmatched)
			c.Check(diff.FunctionsModified, qt.HasLen, 0)
		})
	}
}

// TestFunctionsWithSemantics_ABeginAtomicBodyNamingNoLanguageIsSQL pins the
// language of a declaration that names none and whose body is BEGIN ATOMIC:
// PostgreSQL takes it as LANGUAGE sql, the catalog reports sql, and the two
// compare equal. A quoted body that names no language is still the target's
// plpgsql.
func TestFunctionsWithSemantics_ABeginAtomicBodyNamingNoLanguageIsSQL(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		modified int
	}{
		{name: "a BEGIN ATOMIC body", body: "BEGIN ATOMIC SELECT 1; END", modified: 0},
		{name: "a quoted body", body: "SELECT 1", modified: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}

			compare.FunctionsWithSemantics(
				&schemamodel.Database{Functions: []schemamodel.Function{{Name: "f", Returns: "integer", Body: test.body}}},
				&catalog.Database{Functions: []catalog.Function{{Schema: "public", Name: "f", Returns: "integer", Language: "sql",
					Security: "INVOKER", Volatility: "VOLATILE", Body: test.body}}},
				diff, platform.Postgres, identifier.ForDialect(platform.Postgres), nil,
				schemacomparison.RoutineDefaults{Language: "plpgsql", Security: "INVOKER"},
				capability.Capabilities{},
			)

			c.Assert(diff.FunctionsModified, qt.HasLen, test.modified, qt.Commentf("%v", diff.FunctionsModified))
		})
	}
}
