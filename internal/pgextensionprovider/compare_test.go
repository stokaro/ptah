package pgextensionprovider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/pgextensionprovider"
)

func newRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	var targets []engine.Target
	for _, name := range pgextensionprovider.Targets() {
		targets = append(targets, engine.Target{Name: name})
	}
	return must.Must(engine.New(engine.Provider{ID: "example.org/targets", Targets: targets}, pgextensionprovider.Provider()))
}

func declared(name string, extension pgextension.DesiredExtension) schemaext.Object {
	return must.Must(pgextension.DesiredObject(pgextension.Ref(name), extension))
}

func installed(name string, extension pgextension.ObservedExtension) schemaext.Object {
	return must.Must(pgextension.ObservedObject(pgextension.Ref(name), extension))
}

// trgm is pg_trgm 1.5 in public, which may move.
func trgm() pgextension.ObservedExtension {
	return pgextension.ObservedExtension{Schema: "public", Version: "1.5", Relocatable: true}
}

// comparison compares desired with current on PostgreSQL, both sources
// describing every extension, on a target that stores an extension's comment.
func comparison(desired, current []schemaext.Object) schemaext.ObjectComparisonRequest {
	return schemaext.ObjectComparisonRequest{
		Target: "postgres", Identifiers: identifier.ForDialect("postgres"), Capabilities: capability.Postgres17(),
		Desired: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(desired...)), Coverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired))},
		Current: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(current...)), Coverage: must.Must(pgextension.CompleteCoverage(schemaext.Observed))},
	}
}

// originated states where each side of request was read from.
func originated(request schemaext.ObjectComparisonRequest, desired, current schemaext.Origin) schemaext.ObjectComparisonRequest {
	request.DesiredOrigin, request.CurrentOrigin = desired, current
	return request
}

// crypto is pgcrypto 1.4 in public with the comment its control file gives,
// as a read of PostgreSQL 18 reports it.
func crypto() pgextension.ObservedExtension {
	return pgextension.ObservedExtension{Schema: "public", Version: "1.4", Comment: new("cryptographic functions")}
}

func excluding(names ...string) []schemaext.Exclusion {
	exclusions := make([]schemaext.Exclusion, 0, len(names))
	for _, name := range names {
		exclusions = append(exclusions, schemaext.Exclusion{Kind: coverage.Extension, Name: name})
	}
	return exclusions
}

// requiring names extensions as a desired value of another owner requires
// them, under the common extension kind; see [schemaext.Requirer].
func requiring(names ...string) []objectidentity.ID {
	refs := make([]objectidentity.ID, 0, len(names))
	for _, name := range names {
		refs = append(refs, pgextension.Subject(pgextension.Ref(name)))
	}
	return refs
}

func column(name, columnType string) schemaext.DeclaredColumn {
	return schemaext.DeclaredColumn{Table: objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "documents"), Name: name, Type: columnType}
}

// TestCompareExtensions_LeavesWhatAgrees pins the declarations and reads that
// plan nothing: an extension that agrees once the server's defaults are
// resolved, a read against a document that leaves its version and comment to
// the server, one the run excludes, one a declared column's type needs, one a
// desired value requires, one the server installs everywhere, and one the
// desired source did not describe.
func TestCompareExtensions_LeavesWhatAgrees(t *testing.T) {
	commented := trgm()
	commented.Comment = new("text similarity")
	tests := []struct {
		name    string
		request func() schemaext.ObjectComparisonRequest
	}{
		{name: "a declaration naming nothing", request: func() schemaext.ObjectComparisonRequest {
			return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{})}, []schemaext.Object{installed("pg_trgm", trgm())})
		}},
		{name: "the default schema and the installed version written out", request: func() schemaext.ObjectComparisonRequest {
			return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Schema: "public", Version: " 1.5 "})},
				[]schemaext.Object{installed("pg_trgm", trgm())})
		}},
		{name: "the default schema named where a document compared as the current side names none", request: func() schemaext.ObjectComparisonRequest {
			return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Schema: "public"})},
				[]schemaext.Object{installed("pg_trgm", pgextension.ObservedExtension{Version: "1.5"})})
		}},
		{name: "a held comment with surrounding space", request: func() schemaext.ObjectComparisonRequest {
			spaced := trgm()
			spaced.Comment = new(" text similarity\n")
			return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Comment: "text similarity"})},
				[]schemaext.Object{installed("pg_trgm", spaced)})
		}},
		{name: "the comment the extension holds", request: func() schemaext.ObjectComparisonRequest {
			return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Comment: " text similarity "})},
				[]schemaext.Object{installed("pg_trgm", commented)})
		}},
		{name: "a comment where the target stores none", request: func() schemaext.ObjectComparisonRequest {
			request := comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Comment: "trigrams"})},
				[]schemaext.Object{installed("pg_trgm", trgm())})
			request.Capabilities = capability.Postgres17().With(capability.ExtensionComments, false)
			return request
		}},
		{name: "an excluded extension installed and not declared", request: func() schemaext.ObjectComparisonRequest {
			request := comparison(nil, []schemaext.Object{installed("plpgsql", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.0"})})
			request.Exclusions = excluding("plpgsql")
			return request
		}},
		{name: "an excluded extension declared and not installed", request: func() schemaext.ObjectComparisonRequest {
			request := comparison([]schemaext.Object{declared("adminpack", pgextension.DesiredExtension{})}, nil)
			request.Exclusions = excluding("adminpack")
			return request
		}},
		{name: "an excluded extension declared elsewhere than it is installed", request: func() schemaext.ObjectComparisonRequest {
			request := comparison([]schemaext.Object{declared("plpgsql", pgextension.DesiredExtension{Schema: "ext"})},
				[]schemaext.Object{installed("plpgsql", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.0"})})
			request.Exclusions = excluding("plpgsql")
			return request
		}},
		{name: "an extension a declared column's type needs", request: func() schemaext.ObjectComparisonRequest {
			request := comparison(nil, []schemaext.Object{installed("vector", pgextension.ObservedExtension{Schema: "public", Version: "0.8.0"})})
			request.DeclaredColumns = []schemaext.DeclaredColumn{column("embedding", "VECTOR(384)[]")}
			return request
		}},
		{name: "an extension a desired value requires", request: func() schemaext.ObjectComparisonRequest {
			request := comparison(nil, []schemaext.Object{installed("timescaledb", pgextension.ObservedExtension{Schema: "public", Version: "2.30.2"})})
			request.Required = requiring("timescaledb")
			return request
		}},
		{name: "a read's version and comment against a document that names neither", request: func() schemaext.ObjectComparisonRequest {
			return comparison([]schemaext.Object{declared("pg_stat_statements", pgextension.DesiredExtension{
				Schema: "pg_catalog", Version: "1.10-yb-2.1", Comment: "track planning and execution statistics of all SQL statements executed",
			})}, []schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "pg_catalog"})})
		}},
		{
			// schema diff --from doc.sql --to <db>: what the document leaves
			// out is the server's, and the read states what its server gave.
			name: "a read's version and comment against a document that names neither",
			request: func() schemaext.ObjectComparisonRequest {
				read := crypto()
				return originated(comparison([]schemaext.Object{declared("pgcrypto", *read.Desired())},
					[]schemaext.Object{installed("pgcrypto", pgextension.ObservedExtension{})}), schemaext.OriginRead, schemaext.OriginDocument)
			},
		},
		{
			name: "a read's comment against a document that names a version and no comment",
			request: func() schemaext.ObjectComparisonRequest {
				read := crypto()
				return originated(comparison([]schemaext.Object{declared("pgcrypto", *read.Desired())},
					[]schemaext.Object{installed("pgcrypto", pgextension.ObservedExtension{Version: "1.4"})}), schemaext.OriginRead, schemaext.OriginDocument)
			},
		},
		{
			// The reverse, schema diff --from <db> --to doc.sql: a declaration
			// compares only what it states.
			name: "a document that names neither against a read",
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pgcrypto", pgextension.DesiredExtension{})},
					[]schemaext.Object{installed("pgcrypto", crypto())}), schemaext.OriginDocument, schemaext.OriginRead)
			},
		},
		{
			name: "a document that names the version and no comment against a read",
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pgcrypto", pgextension.DesiredExtension{Version: "1.4"})},
					[]schemaext.Object{installed("pgcrypto", crypto())}), schemaext.OriginDocument, schemaext.OriginRead)
			},
		},
		{
			name: "two documents that name the same version and no comment",
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pgcrypto", pgextension.DesiredExtension{Version: "1.4"})},
					[]schemaext.Object{installed("pgcrypto", pgextension.ObservedExtension{Version: "1.4"})}), schemaext.OriginDocument, schemaext.OriginDocument)
			},
		},
		{name: "an extension YugabyteDB installs everywhere", request: func() schemaext.ObjectComparisonRequest {
			request := comparison(nil, []schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.10"})})
			request.Target = "yugabytedb"
			return request
		}},
		{name: "an extension the desired source did not describe", request: func() schemaext.ObjectComparisonRequest {
			request := comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
			request.Desired.Coverage = must.Must(pgextension.Coverage(schemaext.Desired,
				schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the document left extensions out"}, nil))
			return request
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := newRuntime(c).CompareObjects(t.Context(), test.request())

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// TestCompareExtensions_FindsChanges pins each difference a comparison plans,
// and the controls that show the rules above are narrow: a server's
// everywhere-extension is its own only on that server, a column's type
// needs only the extension that supplies it, and a requirement keeps only the
// extension it names, spelled exactly, under the common extension kind.
func TestCompareExtensions_FindsChanges(t *testing.T) {
	tests := []struct {
		name    string
		request func() schemaext.ObjectComparisonRequest
		want    *pgextension.Change
	}{
		{name: "an installation", want: &pgextension.Change{After: &pgextension.DesiredExtension{Version: "1.6"}},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Version: "1.6"})}, nil)
			}},
		{name: "a drop", want: &pgextension.Change{Before: new(trgm())},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{name: "a raised version", want: &pgextension.Change{Before: new(trgm()), After: &pgextension.DesiredExtension{Version: "1.6"}},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Version: "1.6"})}, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{name: "a move", want: &pgextension.Change{Before: new(trgm()), After: &pgextension.DesiredExtension{Schema: "ext"}, Schema: "ext"},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Schema: "ext"})}, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{name: "a comment", want: &pgextension.Change{Before: new(trgm()), After: &pgextension.DesiredExtension{Comment: "trigrams"}, Comment: true},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Comment: "trigrams"})}, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{
			name: "control: a comment a document states",
			want: &pgextension.Change{
				Before: &pgextension.ObservedExtension{Schema: "pg_catalog", Comment: new("statements")},
				After:  &pgextension.DesiredExtension{Schema: "pg_catalog", Comment: "track statements"}, Comment: true,
			},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_stat_statements", pgextension.DesiredExtension{
					Schema: "pg_catalog", Version: "1.10", Comment: "track statements",
				})}, []schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "pg_catalog", Comment: new("statements")})})
			},
		},
		{
			name: "control: a version a document names",
			want: &pgextension.Change{
				Before: &pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.9"},
				After:  &pgextension.DesiredExtension{Schema: "pg_catalog", Version: "1.10"},
			},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_stat_statements", pgextension.DesiredExtension{Schema: "pg_catalog", Version: "1.10"})},
					[]schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.9"})})
			},
		},
		{
			// A file-to-file schema diff whose --to pins a version the --from
			// file leaves out (stokaro/ptah#7361).
			name: "a version a document pins against a document that names none",
			want: &pgextension.Change{Before: &pgextension.ObservedExtension{}, After: &pgextension.DesiredExtension{Version: "1.5"}},
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Version: "1.5"})},
					[]schemaext.Object{installed("pg_trgm", pgextension.ObservedExtension{})}), schemaext.OriginDocument, schemaext.OriginDocument)
			},
		},
		{
			name: "a comment a document states against a document that states none",
			want: &pgextension.Change{
				Before: &pgextension.ObservedExtension{Version: "1.5"},
				After:  &pgextension.DesiredExtension{Version: "1.5", Comment: "trigrams"}, Comment: true,
			},
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Version: "1.5", Comment: "trigrams"})},
					[]schemaext.Object{installed("pg_trgm", pgextension.ObservedExtension{Version: "1.5"})}), schemaext.OriginDocument, schemaext.OriginDocument)
			},
		},
		{
			name: "the reverse: a version a document pins against a read",
			want: &pgextension.Change{Before: new(trgm()), After: &pgextension.DesiredExtension{Version: "1.6"}},
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Version: "1.6"})},
					[]schemaext.Object{installed("pg_trgm", trgm())}), schemaext.OriginDocument, schemaext.OriginRead)
			},
		},
		{
			name: "the reverse: a comment a document states against a read without one",
			want: &pgextension.Change{Before: new(trgm()), After: &pgextension.DesiredExtension{Comment: "trigrams"}, Comment: true},
			request: func() schemaext.ObjectComparisonRequest {
				return originated(comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Comment: "trigrams"})},
					[]schemaext.Object{installed("pg_trgm", trgm())}), schemaext.OriginDocument, schemaext.OriginRead)
			},
		},
		{
			// Without origins a current side that names a version reads as a
			// read, so its missing comment is compared.
			name: "control: a read's comment against a version without a comment, origins unstated",
			want: &pgextension.Change{
				Before: &pgextension.ObservedExtension{Version: "1.4"},
				After:  &pgextension.DesiredExtension{Schema: "public", Version: "1.4", Comment: "cryptographic functions", IfNotExists: true}, Comment: true,
			},
			request: func() schemaext.ObjectComparisonRequest {
				read := crypto()
				return comparison([]schemaext.Object{declared("pgcrypto", *read.Desired())},
					[]schemaext.Object{installed("pgcrypto", pgextension.ObservedExtension{Version: "1.4"})})
			},
		},
		{name: "control: YugabyteDB's everywhere-extension on PostgreSQL", want: &pgextension.Change{Before: &pgextension.ObservedExtension{Schema: "public", Version: "1.10"}},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison(nil, []schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "public", Version: "1.10"})})
			}},
		{name: "control: a column type another extension supplies", want: &pgextension.Change{Before: new(trgm())},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
				request.DeclaredColumns = []schemaext.DeclaredColumn{column("embedding", "vector(3)"), column("tag", "vector_id")}
				return request
			}},
		{name: "control: a requirement of another extension", want: &pgextension.Change{Before: new(trgm())},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
				request.Required = requiring("timescaledb", "PG_TRGM")
				return request
			}},
		{name: "control: a requirement under the owner's own kind", want: &pgextension.Change{Before: new(trgm())},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
				request.Required = []objectidentity.ID{pgextension.Ref("pg_trgm")}
				return request
			}},
		{name: "control: an exclusion spelled otherwise", want: &pgextension.Change{Before: new(trgm())},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("pg_trgm", trgm())})
				request.Exclusions = excluding("PG_TRGM", " pg_trgm", "")
				return request
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := newRuntime(c).CompareObjects(t.Context(), test.request())

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Value, qt.DeepEquals, test.want)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// TestCompareExtensions_WaitsForARead pins that a declaration is not
// installed where the read could not say whether the extension is there: an
// extension installed in another schema would make CREATE EXTENSION IF NOT
// EXISTS a no-op that leaves the declared placement unapplied.
func TestCompareExtensions_WaitsForARead(t *testing.T) {
	c := qt.New(t)
	request := comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Schema: "ext"})}, nil)
	request.Current.Coverage = must.Must(pgextension.Coverage(schemaext.Observed,
		schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "this target cannot report extensions"}, nil))

	result, err := newRuntime(c).CompareObjects(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{Kind: pgextension.ExtensionKind, Subject: pgextension.Ref("pg_trgm"),
		Reason: "whether the extension is installed was not established: this target cannot report extensions"}})
}

// TestCompareExtensions_CountsWhatItCompares pins the counts the inventory
// reports for extensions: an extension both sides hold is matched whether or
// not it differs, an installation is added and a drop removed, and an
// extension the comparison leaves alone or cannot decide is counted on
// neither side, so a database that agrees counts what the declaration does.
func TestCompareExtensions_CountsWhatItCompares(t *testing.T) {
	tests := []struct {
		name    string
		request func() schemaext.ObjectComparisonRequest
		want    schemaext.ObjectCount
	}{
		{name: "an extension that agrees", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind, Matched: 1},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{})}, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{name: "an extension that differs", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind, Matched: 1},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{Schema: "ext"})}, []schemaext.Object{installed("pg_trgm", trgm())})
			}},
		{name: "an installation, a drop and a match", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind, Matched: 1, Added: 1, Removed: 1},
			request: func() schemaext.ObjectComparisonRequest {
				return comparison(
					[]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{}), declared("citext", pgextension.DesiredExtension{})},
					[]schemaext.Object{installed("pg_trgm", trgm()), installed("hstore", pgextension.ObservedExtension{Schema: "public", Version: "1.8"})})
			}},
		{name: "an excluded extension on both sides", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison([]schemaext.Object{declared("adminpack", pgextension.DesiredExtension{})},
					[]schemaext.Object{installed("plpgsql", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.0"})})
				request.Exclusions = excluding("adminpack", "plpgsql")
				return request
			}},
		{name: "an extension a declared column's type needs", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("vector", pgextension.ObservedExtension{Schema: "public", Version: "0.8.0"})})
				request.DeclaredColumns = []schemaext.DeclaredColumn{column("embedding", "VECTOR(384)")}
				return request
			}},
		{name: "an extension YugabyteDB installs everywhere", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison(nil, []schemaext.Object{installed("pg_stat_statements", pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.10"})})
				request.Target = "yugabytedb"
				return request
			}},
		{name: "a declaration the read could not decide", want: schemaext.ObjectCount{Kind: pgextension.ChangeKind},
			request: func() schemaext.ObjectComparisonRequest {
				request := comparison([]schemaext.Object{declared("pg_trgm", pgextension.DesiredExtension{})}, nil)
				request.Current.Coverage = must.Must(pgextension.Coverage(schemaext.Observed,
					schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "this target cannot report extensions"}, nil))
				return request
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := newRuntime(c).CompareObjects(t.Context(), test.request())

			c.Assert(err, qt.IsNil)
			c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{test.want})
		})
	}
}

func TestExtensionReferences(t *testing.T) {
	for _, test := range []struct {
		name  string
		refs  schemaext.DeclarationReferences
		drops int
	}{
		{name: "domain", refs: schemaext.DeclarationReferences{Types: []string{"extras.my_type"}}},
		{name: "class", refs: schemaext.DeclarationReferences{OperatorClasses: []string{"my_ops"}}},
		{name: "function", refs: schemaext.DeclarationReferences{Expressions: []string{`extras."make_id" /* key */ ()`}}},
		{name: "wrong schema", refs: schemaext.DeclarationReferences{Expressions: []string{"other.make_id()"}}, drops: 1},
		{name: "literal and comment", refs: schemaext.DeclarationReferences{Expressions: []string{`'make_id()' /* make_id() */`}}, drops: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := comparison(nil, []schemaext.Object{installed("extras", pgextension.ObservedExtension{
				Schema: "extras", Version: "1.0", Provides: []string{"my_type", "my_ops", "make_id"},
			})})
			request.References = test.refs
			result, err := newRuntime(c).CompareObjects(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, test.drops)
		})
	}
}
