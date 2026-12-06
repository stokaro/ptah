package mysqllike_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
	"ptah.run/internal/renderdiag"
)

// newRenderer builds the shared renderer for one member of the family.
func newRenderer(dialect string) *mysqllike.Renderer {
	return mysqllike.NewWithCapabilities(dialect, &bufwriter.Writer{}, capability.ForDialect(dialect))
}

// TestVisitNode_DropFunctionQualifiedNameIsTwoIdentifiers pins the quoting of a
// schema-qualified function name.
//
// A function read back from the catalog carries its database as a schema, and
// the diff names removals by DBFunction.QualifiedName(), so the drop path is
// handed `ptah_test.f_c` rather than `f_c`. Quoting that whole string as one
// identifier yields
//
//	DROP FUNCTION IF EXISTS `ptah_test.f_c`
//
// which names a function whose name literally contains a dot. The real routine
// is never dropped, so the diff re-plans the same drop forever.
//
// The defect was reachable only once the reader started returning functions:
// before that FunctionsRemoved was permanently empty on these targets and no
// drop was ever planned. Live against MySQL 26.7.0, the one-identifier form
// left two stray routines in information_schema.ROUTINES across an apply, and
// the two-identifier form dropped them and converged.
//
// The DROP VIEW path already quotes this way; this holds the function path to
// the same rule rather than fixing the instance.
func TestVisitNode_DropFunctionQualifiedNameIsTwoIdentifiers(t *testing.T) {
	tests := []struct {
		name string
		node *ast.DropFunctionNode
		want string
	}{
		{
			name: "qualified",
			node: &ast.DropFunctionNode{Name: "ptah_test.f_c", IfExists: true},
			want: "DROP FUNCTION IF EXISTS `ptah_test`.`f_c`;",
		},
		{
			name: "bare name is untouched",
			node: &ast.DropFunctionNode{Name: "f_c", IfExists: true},
			want: "DROP FUNCTION IF EXISTS `f_c`;",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				c.Assert(r.VisitNode(test.node), qt.IsNil)
				c.Check(r.Output(), qt.Contains, test.want)
			})
		}
	}
}

// TestVisitNode_CreateFunctionLanguageDecidesWhetherTheBodyCanRun pins which
// declarations this target generates DDL for, and which it names and skips.
//
// MySQL and MariaDB run exactly one routine language, SQL. A function declared
// LANGUAGE plpgsql is PostgreSQL procedural code and no envelope makes it run
// here: the shared 014-rls-functions fixture declares
// `RETURNS VOID ... BEGIN PERFORM set_config(...); END;`, and rendering that as
// MySQL DDL reached Error 1064 on MySQL 26.7.0 at the return type, before the
// body was parsed.
//
// It is a SKIP and not a refusal, deliberately. A refusal breaks applying one
// schema across postgres, mysql and mariadb, and Ptah has no way to scope a
// declared object to a dialect: `//ptah:schema:function` takes no `platform=`
// or `dialect=` attribute, and unknown attributes are a hard parse error. Until
// a declaration can say "this object is PostgreSQL's", the skip is what lets a
// multi-dialect schema exist at all.
//
// The `sql` and unset rows are the control, and they are the point. Skipping
// EVERY function would be `-- CREATE FUNCTION f1 not supported in MySQL` in a
// new spelling -- the false claim about the engine that stokaro/ptah#929 is
// about -- and it would make capability.Functions vacuous again. A body this
// target can run still becomes real DDL, which is what the live round trip in
// integration/gonative asserts.
func TestVisitNode_CreateFunctionLanguageDecidesWhetherTheBodyCanRun(t *testing.T) {
	tests := []struct {
		name     string
		language string
		want     string
	}{
		{
			name: "sql is generated", language: "sql",
			want: "CREATE FUNCTION `fn`() RETURNS int DETERMINISTIC RETURN 1;",
		},
		{
			name: "unset is generated", language: "",
			want: "CREATE FUNCTION `fn`() RETURNS int DETERMINISTIC RETURN 1;",
		},
		{
			name: "uppercase SQL is generated", language: "SQL",
			want: "CREATE FUNCTION `fn`() RETURNS int DETERMINISTIC RETURN 1;",
		},
		{
			name: "plpgsql is named and skipped", language: "plpgsql",
			want: "CREATE FUNCTION `fn` declares language plpgsql, which this target does not run; skipped.",
		},
		{
			name: "plpython is named and skipped", language: "plpython3u",
			want: "CREATE FUNCTION `fn` declares language plpython3u, which this target does not run; skipped.",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(&ast.CreateFunctionNode{
					Name: "fn", Returns: "int", Volatility: "IMMUTABLE",
					Language: test.language, Body: "RETURN 1",
				})

				c.Assert(err, qt.IsNil)
				c.Check(r.Output(), qt.Contains, test.want)
				// Whatever the answer, it never blames the engine.
				c.Check(r.Output(), qt.Not(qt.Contains), "not supported in")
			})
		}
	}
}

// TestVisitNode_CreateFunctionInJavaScript pins how a routine in JavaScript is
// written. MySQL runs it, so its LANGUAGE clause is written and its source
// becomes a string literal, which MySQL 26.10.0 stores as the source; a
// semicolon in the source stays inside the literal, where a script splitter
// cannot end the statement. Without the clause the source was written as an
// SQL body, and MySQL refused it with Error 1064. MariaDB runs no JavaScript,
// so the routine is named and skipped there, as a routine in any other
// language is.
func TestVisitNode_CreateFunctionInJavaScript(t *testing.T) {
	for _, test := range []struct {
		dialect string
		node    ast.CreateFunctionNode
		want    string
	}{
		{
			dialect: "mysql",
			node: ast.CreateFunctionNode{
				Name: "fn", Parameters: "x int", Returns: "int", Volatility: "IMMUTABLE",
				Language: "javascript", Body: `let y = x; return y + 1 /* it's \n */;`,
			},
			want: "CREATE FUNCTION `fn`(x int) RETURNS int DETERMINISTIC LANGUAGE JAVASCRIPT " +
				`AS 'let y = x; return y + 1 /* it''s \\n */;';`,
		},
		{
			dialect: "mysql",
			node: ast.CreateFunctionNode{
				Name: "p", Kind: "procedure", Parameters: "IN x int", Volatility: "VOLATILE",
				Security: "INVOKER", Language: "JavaScript", Body: "console.log(x)",
			},
			want: "CREATE PROCEDURE `p`(IN x int) READS SQL DATA SQL SECURITY INVOKER " +
				"LANGUAGE JAVASCRIPT AS 'console.log(x)';",
		},
		{
			dialect: "mariadb",
			node: ast.CreateFunctionNode{
				Name: "fn", Returns: "int", Volatility: "IMMUTABLE", Language: "javascript", Body: "return 1",
			},
			want: "CREATE FUNCTION `fn` declares language javascript, which this target does not run; skipped.",
		},
	} {
		t.Run(test.dialect+"/"+test.node.Name, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer(test.dialect)

			err := r.VisitNode(&test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(r.Output(), qt.Contains, test.want)
		})
	}
}

// TestVisitNode_CreateFunctionInJavaScriptOnAnOlderServer refuses a routine
// in JavaScript on a MySQL server that has no LANGUAGE clause, as the 8.0
// presets resolve, before anything is written: 8.0.46 refuses the statement
// with Error 1064, and each statement of the plan before it has already
// committed. The control renders the same routine on 8.4.
func TestVisitNode_CreateFunctionInJavaScriptOnAnOlderServer(t *testing.T) {
	routines := []ast.CreateFunctionNode{
		{Name: "fn", Returns: "int", Volatility: "IMMUTABLE", Language: "javascript", Body: "return 1"},
		{Name: "p", Kind: "procedure", Volatility: "VOLATILE", Language: "JavaScript", Body: "console.log(1)"},
	}
	for _, node := range routines {
		t.Run(node.Name, func(t *testing.T) {
			c := qt.New(t)
			older := mysqllike.NewWithCapabilities("mysql", &bufwriter.Writer{}, capability.MySQL8029())
			current := mysqllike.NewWithCapabilities("mysql", &bufwriter.Writer{}, capability.MySQL84())

			err := older.VisitNode(&node)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, "(?s).*declares language javascript, which the target server does not store: "+
				"MySQL stores a routine in a language other than SQL from 8.2.*")
			c.Assert(older.Output(), qt.Equals, "")
			c.Assert(current.VisitNode(&node), qt.IsNil)
			c.Assert(current.Output(), qt.Contains, "LANGUAGE JAVASCRIPT AS")
		})
	}
}

// TestVisitNode_CreateFunctionSkipNamesTheWordThatSettlesIt pins the hint a
// skip carries: a function declared in plpgsql is not generated here, and the
// message names the declaration that would be, language="sql" or none.
func TestVisitNode_CreateFunctionSkipNamesTheWordThatSettlesIt(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer(dialect)

			err := r.VisitNode(&ast.CreateFunctionNode{
				Name: "fn", Returns: "int", Volatility: "IMMUTABLE",
				Language: "plpgsql", Body: "RETURN 1",
			})

			c.Assert(err, qt.IsNil)
			c.Check(r.Output(), qt.Contains, `declare language="sql" or no language`)
			// Every added line is a comment: a skipped function must leave no
			// executable statement behind.
			for line := range strings.SplitSeq(strings.TrimSpace(r.Output()), "\n") {
				c.Check(strings.HasPrefix(strings.TrimSpace(line), "--"), qt.IsTrue,
					qt.Commentf("line is not a comment: %s", line))
			}
		})
	}
}

// TestVisitNode_CreateFunctionQualifiedNameIsTwoIdentifiers holds the create half to
// the same rule as the drop half above.
func TestVisitNode_CreateFunctionQualifiedNameIsTwoIdentifiers(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer(dialect)

			err := r.VisitNode(&ast.CreateFunctionNode{
				Name: "ptah_test.f_c", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1",
			})

			c.Assert(err, qt.IsNil)
			c.Check(r.Output(), qt.Contains, "CREATE FUNCTION `ptah_test`.`f_c`() RETURNS int DETERMINISTIC RETURN 1;")
			c.Check(r.Output(), qt.Not(qt.Contains), "`ptah_test.f_c`")
		})
	}
}

// TestVisitNode_CreateFunctionRendersExactlyOneStatement pins the invariant that
// makes an element of GetOrderedCreateStatements executable as it stands.
//
// A visitor that emits its own `DROP FUNCTION IF EXISTS` in front of every
// CREATE puts two statements in one element. The planner splits its output
// before executing, so that path survives it; the compatibility dev-database
// path does not. `materializeOnDev` passes each element unchanged to
// ExecuteSQL, and convertMySQLURL does not enable go-sql-driver's
// multiStatements option, so materializing any desired schema containing a
// function fails. Measured through dbschema.ConnectToDatabase on both engines
// with the default DSN:
//
//	Error 1064 (42000): ... near 'CREATE FUNCTION `p_fn`(a INT) RETURNS int
//	DETERMINISTIC SQL SECURITY INVOKER ...' at line 2
//
// The drop a replacement needs is a separate node the MySQL-family planner
// emits; see its own test for that half. Counting semicolons is the
// cheapest statement of the rule that a mutant restoring the prefix fails.
func TestVisitNode_CreateFunctionRendersExactlyOneStatement(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer(dialect)

			err := r.VisitNode(&ast.CreateFunctionNode{
				Name: "fn", Parameters: "a INT", Returns: "int",
				Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
			})

			c.Assert(err, qt.IsNil)
			c.Check(strings.Count(r.Output(), ";"), qt.Equals, 1)
			c.Check(r.Output(), qt.Not(qt.Contains), "DROP FUNCTION")
		})
	}
}

// TestVisitNode_CreateFunctionVolatilityIsDistinguishableAfterARead pins the write
// half of the volatility round trip at the renderer.
//
// Rendering STABLE and VOLATILE as the same characteristic leaves a read unable
// to tell them apart: a declared STABLE function then reports
// `volatility: VOLATILE -> STABLE` after a successful apply and plans the same
// destructive replacement forever. The measurements behind the three
// clauses are in mysqlroutine.Characteristic; this holds the renderer to them.
func TestVisitNode_CreateFunctionVolatilityIsDistinguishableAfterARead(t *testing.T) {
	tests := []struct {
		name       string
		volatility string
		want       string
	}{
		{name: "immutable", volatility: "IMMUTABLE", want: "DETERMINISTIC RETURN 1;"},
		{name: "stable", volatility: "STABLE", want: "NOT DETERMINISTIC NO SQL RETURN 1;"},
		{name: "volatile", volatility: "VOLATILE", want: "READS SQL DATA RETURN 1;"},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(&ast.CreateFunctionNode{
					Name: "fn", Returns: "int", Volatility: test.volatility, Body: "RETURN 1",
				})

				c.Assert(err, qt.IsNil)
				c.Check(r.Output(), qt.Contains, test.want)
			})
		}
	}
}

// TestVisitNode_CreateFunctionWritesTheSecurityModeItStates pins that a
// routine is written with the SQL SECURITY it states, and with none where it
// states none: the server then applies DEFINER, its own default for a routine
// created by hand, which the comparison reads an unstated mode as.
func TestVisitNode_CreateFunctionWritesTheSecurityModeItStates(t *testing.T) {
	tests := []struct {
		name     string
		security string
		want     string
	}{
		{name: "definer", security: "DEFINER", want: "READS SQL DATA SQL SECURITY DEFINER RETURN 1;"},
		{name: "invoker", security: "INVOKER", want: "READS SQL DATA SQL SECURITY INVOKER RETURN 1;"},
		{name: "none stated", security: "", want: "READS SQL DATA RETURN 1;"},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(&ast.CreateFunctionNode{
					Name: "fn", Returns: "int", Security: test.security, Volatility: "VOLATILE", Body: "RETURN 1",
				})

				c.Assert(err, qt.IsNil)
				c.Check(r.Output(), qt.Contains, test.want)
			})
		}
	}
}

// TestVisitNode_CreateFunctionWritesTheRoutineComment pins that a routine's
// own comment is written as the COMMENT characteristic, where the server
// keeps it with the routine, and that the note a planner writes above the
// statement is not. A routine created again without the clause loses its
// comment, which is what a plan, a rollback and a down file did.
func TestVisitNode_CreateFunctionWritesTheRoutineComment(t *testing.T) {
	tests := []struct {
		name string
		node *ast.CreateFunctionNode
		want string
	}{
		{
			name: "a function",
			node: &ast.CreateFunctionNode{
				Name: "fn", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1",
				Comment: "Modify function fn: comment", Description: "it's the count",
			},
			want: "-- Modify function fn: comment\nCREATE FUNCTION `fn`() RETURNS int DETERMINISTIC COMMENT 'it''s the count' RETURN 1;\n",
		},
		{
			name: "a procedure",
			node: &ast.CreateFunctionNode{
				Name: "p", Kind: "procedure", Security: "INVOKER", Volatility: "IMMUTABLE", Body: "SELECT 1", Description: "counts",
			},
			want: "CREATE PROCEDURE `p`() DETERMINISTIC SQL SECURITY INVOKER COMMENT 'counts' SELECT 1;\n",
		},
		{
			name: "no comment",
			node: &ast.CreateFunctionNode{Name: "fn", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1"},
			want: "CREATE FUNCTION `fn`() RETURNS int DETERMINISTIC RETURN 1;\n",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(test.node)

				c.Assert(err, qt.IsNil)
				c.Assert(r.Output(), qt.Equals, test.want)
			})
		}
	}
}

// TestVisitNode_CreateFunctionRefusesValuesItCannotRepresent holds the refusal seam.
//
// Dropping either silently produces the same permanent drift: an unknown
// security mode emits no clause at all, so MySQL applies its DEFINER default
// and every later comparison reports `security: DEFINER -> INVKOER` -- measured
// live on both engines. An operator who asked for invoker rights gets definer
// rights AND a diff that never closes.
//
// The refusal happens before anything is written, which is load-bearing: the
// planner emits a DROP in front of this node, and a CREATE refused after that
// drop was rendered would leave a migration whose only effect is deletion.
func TestVisitNode_CreateFunctionRefusesValuesItCannotRepresent(t *testing.T) {
	tests := []struct {
		name string
		node *ast.CreateFunctionNode
		want string
	}{
		{
			name: "misspelled security mode",
			node: &ast.CreateFunctionNode{
				Name: "fn", Returns: "int", Volatility: "IMMUTABLE",
				Language: "sql", Security: "INVKOER", Body: "RETURN 1",
			},
			want: "INVKOER",
		},
		{
			name: "unknown volatility",
			node: &ast.CreateFunctionNode{
				Name: "fn", Returns: "int", Volatility: "STABEL",
				Language: "sql", Body: "RETURN 1",
			},
			want: "STABEL",
		},
		{
			// REAL reads back as double or float depending on the connection's
			// sql_mode, so no single normalization is right for both.
			name: "sql-mode-dependent REAL",
			node: &ast.CreateFunctionNode{
				Name: "fn", Returns: "REAL", Volatility: "IMMUTABLE",
				Language: "sql", Body: "RETURN 1",
			},
			want: "REAL_AS_FLOAT",
		},
		{
			// NATIONAL VARCHAR and VARCHAR report the same DTD_IDENTIFIER and
			// differ only in a charset column this comparison does not read.
			name: "national character set parameter",
			node: &ast.CreateFunctionNode{
				Name: "fn", Parameters: "a NATIONAL VARCHAR(10)", Returns: "int",
				Volatility: "IMMUTABLE", Language: "sql", Body: "RETURN 1",
			},
			want: "character set",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(test.node)

				c.Assert(err, qt.IsNotNil)
				c.Check(err.Error(), qt.Contains, test.want)
				c.Check(r.Output(), qt.Equals, "")
			})
		}
	}
}

// TestVisitNode_CreateFunctionKeepsTheDataAccessTheTargetAccepts writes a NOT
// DETERMINISTIC function's CONTAINS SQL where the target accepts it, and READS
// SQL DATA where it is not known to, with a warning before the statement and
// an omission naming what the function loses. With binary logging on and
// log_bin_trust_function_creators off, MySQL 26.10 and MariaDB 12.3 refuse the
// cell with Error 1418, so a plan that dropped the function would lose it.
func TestVisitNode_CreateFunctionKeepsTheDataAccessTheTargetAccepts(t *testing.T) {
	tests := []struct {
		name          string
		unchecked     bool
		want          string
		wantOmissions []renderdiag.Omission
	}{
		{name: "accepted", unchecked: true,
			want: "CREATE FUNCTION `app`.`fn`() RETURNS int NOT DETERMINISTIC CONTAINS SQL RETURN 1;\n"},
		{name: "not known to be accepted",
			want: "-- WARNING: function `app`.`fn` is created READS SQL DATA, not NOT DETERMINISTIC CONTAINS SQL: " +
				"CREATE FUNCTION and ALTER FUNCTION refuse that data access with Error 1418 unless log_bin is off or " +
				"log_bin_trust_function_creators is on, and this target is not known to allow it.\n" +
				"CREATE FUNCTION `app`.`fn`() RETURNS int READS SQL DATA RETURN 1;\n",
			wantOmissions: []renderdiag.Omission{{
				Reason: renderdiag.ReasonUnsupported, Kind: "function", Name: "app.fn", Property: "data access",
				Detail: "NOT DETERMINISTIC CONTAINS SQL", Commented: true,
				Remedy: "apply to a server with log_bin off or log_bin_trust_function_creators on, or declare the function IMMUTABLE",
			}}},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				caps := capability.ForDialect(dialect).With(capability.UncheckedFunctionDataAccess, test.unchecked)
				r := mysqllike.NewWithCapabilities(dialect, &bufwriter.Writer{}, caps)
				sink := &renderdiag.Sink{}
				r.ReportOmissionsTo(sink)

				err := r.VisitNode(&ast.CreateFunctionNode{
					Name: "app.fn", Kind: "function", Returns: "int", Volatility: "VOLATILE",
					DataAccess: "CONTAINS SQL", Body: "RETURN 1",
				})

				c.Assert(err, qt.IsNil)
				c.Check(r.Output(), qt.Equals, test.want)
				c.Check(sink.Omissions(), qt.DeepEquals, test.wantOmissions)
			})
		}
	}
}

// TestVisitNode_AlterCharacteristicsHappyPath writes a routine that differs
// only in characteristics as ALTER FUNCTION or ALTER PROCEDURE, with its data
// access, its security and its comment, and with no body, no deterministic
// flag and no sql_mode around it. A NOT DETERMINISTIC function not known to
// be accepted with CONTAINS SQL is altered READS SQL DATA, with the warning
// CREATE FUNCTION gets: ALTER FUNCTION refuses the cell with Error 1418 too,
// measured on MySQL 26.10 and MariaDB 12.3.
func TestVisitNode_AlterCharacteristicsHappyPath(t *testing.T) {
	tests := []struct {
		name      string
		unchecked bool
		node      *ast.CreateFunctionNode
		want      string
	}{
		{
			name: "a procedure's data access and comment",
			node: &ast.CreateFunctionNode{
				Name: "p", Kind: "procedure", Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA",
				Security: "DEFINER", Description: "writes it's rows", SQLMode: new("NO_ENGINE_SUBSTITUTION"),
				Body: "BEGIN UPDATE t SET n = 1; END", AlterCharacteristics: true,
			},
			want: "ALTER PROCEDURE `p` MODIFIES SQL DATA SQL SECURITY DEFINER COMMENT 'writes it''s rows';\n",
		},
		{
			name: "a function that states no security or comment",
			node: &ast.CreateFunctionNode{
				Name: "app.f", Kind: "function", Returns: "int", Volatility: "IMMUTABLE", DataAccess: "NO SQL",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			want: "ALTER FUNCTION `app`.`f` NO SQL COMMENT '';\n",
		},
		{
			name: "the data access a volatility implies",
			node: &ast.CreateFunctionNode{
				Name: "f", Kind: "function", Returns: "int", Volatility: "VOLATILE", Security: "INVOKER",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			want: "ALTER FUNCTION `f` READS SQL DATA SQL SECURITY INVOKER COMMENT '';\n",
		},
		{
			name: "a data access the target accepts",
			node: &ast.CreateFunctionNode{
				Name: "f", Kind: "function", Returns: "int", Volatility: "VOLATILE", DataAccess: "CONTAINS SQL",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			unchecked: true,
			want:      "ALTER FUNCTION `f` CONTAINS SQL COMMENT '';\n",
		},
		{
			name: "a data access the target is not known to accept",
			node: &ast.CreateFunctionNode{
				Name: "f", Kind: "function", Returns: "int", Volatility: "VOLATILE", DataAccess: "CONTAINS SQL",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			want: "-- WARNING: function `f` is altered READS SQL DATA, not NOT DETERMINISTIC CONTAINS SQL: " +
				"CREATE FUNCTION and ALTER FUNCTION refuse that data access with Error 1418 unless log_bin is off or " +
				"log_bin_trust_function_creators is on, and this target is not known to allow it.\n" +
				"ALTER FUNCTION `f` READS SQL DATA COMMENT '';\n",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				caps := capability.ForDialect(dialect).With(capability.UncheckedFunctionDataAccess, test.unchecked)
				r := mysqllike.NewWithCapabilities(dialect, &bufwriter.Writer{}, caps)

				err := r.VisitNode(test.node)

				c.Assert(err, qt.IsNil)
				c.Check(r.Output(), qt.Equals, test.want)
			})
		}
	}
}

// TestVisitNode_AlterCharacteristicsFailurePath refuses, before anything is
// written, a characteristic the ALTER cannot write, as the CREATE refuses it.
func TestVisitNode_AlterCharacteristicsFailurePath(t *testing.T) {
	tests := []struct {
		name string
		node *ast.CreateFunctionNode
		want string
	}{
		{
			name: "a STABLE routine with another data access",
			node: &ast.CreateFunctionNode{
				Name: "f", Kind: "function", Returns: "int", Volatility: "STABLE", DataAccess: "READS SQL DATA",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			want: "cannot state READS SQL DATA",
		},
		{
			name: "an unknown security mode",
			node: &ast.CreateFunctionNode{
				Name: "f", Kind: "function", Returns: "int", Volatility: "IMMUTABLE", Security: "OWNER",
				Body: "RETURN 1", AlterCharacteristics: true,
			},
			want: "unknown function security mode",
		},
	}

	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRenderer(dialect)

				err := r.VisitNode(test.node)

				c.Assert(err, qt.IsNotNil)
				c.Check(err.Error(), qt.Contains, test.want)
				c.Check(r.Output(), qt.Equals, "")
			})
		}
	}
}
