package atlashclrender_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// nativeInspectedBlockTypes is every top-level block spelling an inspected
// render emits for [inspectedRichDatabase]. It is the list the native surface
// owes its reader: `ptah schema inspect` describes what Ptah models, and the
// compatibility argument for leaving something out belongs to `ptah-compat`
// alone (stokaro/ptah#1251).
var nativeInspectedBlockTypes = []string{
	"composite \"pair\"",
	"data {",
	"domain \"positive\"",
	"enum \"status\"",
	"extension \"pgcrypto\"",
	"function \"touch_accounts\"",
	"materialized \"account_counts\"",
	"permission {",
	"policy \"accounts_all\"",
	"procedure \"reap_accounts\"",
	"range \"intrange\"",
	"role \"app_reader\"",
	"schema \"public\"",
	"sequence \"order_seq\"",
	"table \"accounts\"",
	"trigger \"accounts_touch\"",
	"view \"active_accounts\"",
}

func TestAtlasRefusedBlockCapabilities(t *testing.T) {
	c := qt.New(t)
	c.Assert(
		atlashclrender.AtlasRefusedBlockDialects(),
		qt.DeepEquals,
		[]string{platform.Postgres},
	)
	c.Assert(
		atlashclrender.AtlasRefusedBlockTypes("pgx"),
		qt.DeepEquals,
		[]string{"extension", "policy", "sequence"},
	)
	c.Assert(atlashclrender.AtlasRefusesBlock("pgx", "extension"), qt.IsTrue)
	c.Assert(atlashclrender.AtlasRefusesBlock(platform.SQLite, "extension"), qt.IsFalse)
}

func TestAtlasRefusedBlockTypesReturnsSnapshot(t *testing.T) {
	c := qt.New(t)
	blocks := atlashclrender.AtlasRefusedBlockTypes(platform.Postgres)
	blocks[0] = "mutated"
	c.Assert(atlashclrender.AtlasRefusedBlockTypes(platform.Postgres), qt.Not(qt.Contains), "mutated")
}

// TestRenderInspectedKeepsEveryBlockTypeOnTheNativeSurface fails if a block
// stops being rendered natively.
//
// This is the guard on the other half of stokaro/ptah#1251: the compatibility
// surface omits three block types by default, and nothing about that decision
// may leak into the surface whose job is to describe the database completely. A
// native render that quietly lost a construct would still pass every
// compatibility test in this package, so it is pinned here on its own.
func TestRenderInspectedKeepsEveryBlockTypeOnTheNativeSurface(t *testing.T) {
	for _, block := range nativeInspectedBlockTypes {
		t.Run(block, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspected(inspectedRichDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, block,
				qt.Commentf("native inspect stopped emitting a block it models"))
		})
	}
}

// TestRenderInspectedForAtlasCLIOmitsTheBlocksTheBinaryRefuses pins the three
// block types the compatibility surface leaves out when nothing names them.
//
// Measured against the pinned Atlas community binary v1.3.0 on PostgreSQL 17,
// starting from a file it accepts and adding one bare block:
//
//	extension "pgcrypto" {}     exit 1  postgres: extensions are not supported by this version
//	sequence "order_seq" {}     exit 1  postgres: sequences are not supported by this version
//	policy "accounts_all" {}    exit 1  postgres: policies are not supported by this version
//
// One such block costs the whole file, so a compatibility surface that emits
// one is not compatible in any useful sense.
func TestRenderInspectedForAtlasCLIOmitsTheBlocksTheBinaryRefuses(t *testing.T) {
	for _, block := range []string{"extension \"", "sequence \"", "policy \""} {
		t.Run(block, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(inspectedRichDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Not(qt.Contains), block)
		})
	}
}

// TestRenderInspectedForAtlasCLIKeepsEverythingElse is the other direction, and
// it is what keeps the omission surgical.
//
// Every row here is a block type the pinned binary DROPS rather than refuses:
// measured off the same accepted base, each one exits 0, as does an invented
// `wibble "x" {}`. Exit 0 therefore says only "harmless to the file", which is
// the whole test the compatibility surface applies. Omitting these would cost
// the reader a description and buy nothing.
func TestRenderInspectedForAtlasCLIKeepsEverythingElse(t *testing.T) {
	kept := []string{
		"composite \"pair\"",
		"domain \"positive\"",
		"enum \"status\"",
		"function \"touch_accounts\"",
		"materialized \"account_counts\"",
		"permission {",
		"range \"intrange\"",
		"role \"app_reader\"",
		"schema \"public\"",
		"table \"accounts\"",
		"trigger \"accounts_touch\"",
		"view \"active_accounts\"",
	}

	for _, block := range kept {
		t.Run(block, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(inspectedRichDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, block)
		})
	}
}

// TestRenderInspectedForAtlasCLIReportsEveryOmission pins that nothing is
// dropped quietly, and that the message says how to get the block back.
//
// An inspect output that silently omitted an extension would describe a
// database that does not exist, and the operator reading it has no other way to
// learn what was left out. The omission rides the renderer's existing loss
// diagnostics, which `schema inspect` writes to standard error. Naming the
// environment variable in the message is what makes the capability reachable
// from the place the operator actually meets it.
func TestRenderInspectedForAtlasCLIReportsEveryOmission(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.RenderInspectedForAtlasCLI(inspectedRichDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     "extensions.pgcrypto",
			Message: "omitted from Atlas-compatible schema inspect output: the Atlas community CLI refuses" +
				" a postgres schema file that declares any extension block, and one of them makes the whole" +
				" document unreadable to it; set PTAH_ATLAS_INSPECT_ALL_BLOCKS=1 to keep every block Ptah models",
			AtlasBlock: atlashclrender.AtlasBlockOmitted,
		},
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     "sequences.order_seq",
			Message: "omitted from Atlas-compatible schema inspect output: the Atlas community CLI refuses" +
				" a postgres schema file that declares any sequence block, and one of them makes the whole" +
				" document unreadable to it; set PTAH_ATLAS_INSPECT_ALL_BLOCKS=1 to keep every block Ptah models",
			AtlasBlock: atlashclrender.AtlasBlockOmitted,
		},
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     "rls_policies.accounts_all",
			Message: "omitted from Atlas-compatible schema inspect output: the Atlas community CLI refuses" +
				" a postgres schema file that declares any policy block, and one of them makes the whole" +
				" document unreadable to it; set PTAH_ATLAS_INSPECT_ALL_BLOCKS=1 to keep every block Ptah models",
			AtlasBlock: atlashclrender.AtlasBlockOmitted,
		},
	})
}

// TestRenderInspectedNativeReportsNoOmission pins the native counterpart: the
// surface that drops nothing has nothing to disclose, so an operator cannot
// mistake a native inspect for a filtered one.
func TestRenderInspectedNativeReportsNoOmission(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.RenderInspected(inspectedRichDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
}

// TestRenderInspectedForAtlasCLIOmitsNothingOnSQLite pins that the omission is
// scoped to the dialect it was measured on.
//
// The refusal is the PostgreSQL driver's, not the file format's: measured on
// the pinned binary with a SQLite dev database, `extension`, `sequence` and
// `policy` blocks are all accepted at exit 0, dropped exactly like an invented
// `wibble "x" {}`. Suppressing them there would lose description with no reader
// to please.
func TestRenderInspectedForAtlasCLIOmitsNothingOnSQLite(t *testing.T) {
	kept := []string{"extension \"pgcrypto\"", "sequence \"order_seq\"", "policy \"accounts_all\""}

	for _, block := range kept {
		t.Run(block, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(inspectedRichDatabase(), "main", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.SQLite})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, block)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
		})
	}
}

// TestRenderInspectedForAtlasCLIKeepsABlockTheDocumentNames is the reference
// rule, and the case that forced it is the pinned binary's own defect.
//
// Measured on PostgreSQL 17 for
//
//	CREATE SEQUENCE order_seq;
//	CREATE TABLE orders (id integer NOT NULL DEFAULT nextval('order_seq'::regclass));
//
// that binary's inspect emits `default = sql("nextval('order_seq'::regclass)")`
// and no `sequence` block, exit 0 -- and refuses its own output when it is fed
// back: `pq: relation "order_seq" does not exist`, exit 1. Copying that hole
// would reproduce a defect, and it would take something away that worked:
// Ptah read the same document at exit 0 before any suppression existed.
//
// Each row is one shape in which the surviving document names the object, so a
// scan narrowed to one of them fails the others.
func TestRenderInspectedForAtlasCLIKeepsABlockTheDocumentNames(t *testing.T) {
	tests := []struct {
		name     string
		database func() *schemamodel.Database
		want     string
		wantPath string
	}{
		{
			name:     "a column default calls nextval on the sequence",
			database: sequenceBackedDefaultDatabase,
			want:     "sequence \"order_seq\"",
			wantPath: "sequences.order_seq",
		},
		{
			name: "a view body selects from the sequence",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db.Views = []schemamodel.View{{
					Name: "next_order",
					Body: "SELECT nextval('order_seq') AS n",
				}}
				return db
			},
			want:     "sequence \"order_seq\"",
			wantPath: "sequences.order_seq",
		},
		{
			name: "a permission block targets the sequence",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db.Roles = []schemamodel.Role{{Name: "app_reader", Inherit: true}}
				// A read describes a GRANT on a sequence with the sequence in
				// OnSequence, so the rendered `permission` block carries a
				// traversal naming it. Omitting the sequence under it leaves a
				// reference to a block nothing declares.
				db.Grants = []schemamodel.Grant{{
					Role:       "app_reader",
					OnSequence: "order_seq",
					Privileges: []string{"USAGE"},
				}}
				return db
			},
			want:     "sequence \"order_seq\"",
			wantPath: "sequences.order_seq",
		},
		{
			name: "a permission block spelled as a table grant targets the sequence",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db.Roles = []schemamodel.Role{{Name: "app_reader", Inherit: true}}
				// PostgreSQL accepts GRANT ... ON TABLE for a sequence, so an
				// author may declare the same grant with the sequence in
				// OnTable, and the rendered block names it all the same.
				db.Grants = []schemamodel.Grant{{
					Role:       "app_reader",
					OnTable:    "order_seq",
					Privileges: []string{"USAGE"},
				}}
				return db
			},
			want:     "sequence \"order_seq\"",
			wantPath: "sequences.order_seq",
		},
		{
			// citext is the easy case and, on its own, a false comfort: the
			// extension and the type it supplies are spelled the same word, so
			// matching the extension's own LABEL answers correctly by accident.
			// The two rows below separate the label from what the extension
			// supplies, which is what this rule actually has to get right.
			name: "a column type is the type the extension supplies",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db = withExtension(db, "citext", pgextension.DesiredExtension{Provides: []string{"citext"}})
				db.Fields = append(db.Fields, schemamodel.Field{
					StructName: "Order", Name: "label", Type: "citext",
				})
				return db
			},
			want:     "extension \"citext\"",
			wantPath: "extensions.citext",
		},
		{
			// The regression this front exists for. `isn` supplies the type
			// `isbn`; the word "isn" appears nowhere in the document, so the
			// label rule omitted the extension and left `code isbn` behind.
			// Measured on PostgreSQL 17.10: neither Ptah nor the pinned binary
			// could then read the result -- `type "isbn" does not exist`, exit 1
			// from both -- so the omission was not even a compatibility win.
			name: "a column type is supplied by an extension spelled differently",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db = withExtension(db, "isn", pgextension.DesiredExtension{Provides: []string{"ean13", "isbn", "isbn13", "issn", "upc"}})
				db.Fields = append(db.Fields, schemamodel.Field{
					StructName: "Order", Name: "code", Type: "isbn",
				})
				return db
			},
			want:     "extension \"isn\"",
			wantPath: "extensions.isn",
		},
		{
			// The function-only shape: nothing in a document ever spells a type
			// supplied by pgcrypto, only a call. Measured on PostgreSQL 17.10,
			// gen_salt is pgcrypto's and has no core equivalent, so a document
			// that drops the extension stops resolving.
			name: "a column default calls a function the extension supplies",
			database: func() *schemamodel.Database {
				db := standaloneSequenceDatabase()
				db = withExtension(db, "pgcrypto", pgextension.DesiredExtension{Provides: []string{"crypt", "digest", "gen_salt", "hmac"}})
				db.Fields = append(db.Fields, schemamodel.Field{
					StructName: "Order", Name: "salt", Type: "text",
					DefaultExpr: "gen_salt('bf'::text)",
				})
				return db
			},
			want:     "extension \"pgcrypto\"",
			wantPath: "extensions.pgcrypto",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(test.database(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, test.want,
				qt.Commentf("the document names this object, so omitting its block leaves a dangling reference"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, test.wantPath), qt.Contains,
				"kept in Atlas-compatible schema inspect output because another object in this document depends on it",
				qt.Commentf("keeping a block the pinned binary refuses has to be reported, not silently done"))
		})
	}
}

// TestRenderInspectedForAtlasCLIOmitsAnUnreferencedSequence is the control for
// the rule above: without the reference, the same sequence goes.
//
// Without this row the reference rule could be satisfied by never omitting a
// sequence at all, which would make the whole front a no-op.
func TestRenderInspectedForAtlasCLIOmitsAnUnreferencedSequence(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.RenderInspectedForAtlasCLI(standaloneSequenceDatabase(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Not(qt.Contains), "sequence \"order_seq\"")
	c.Assert(diagnosticMessageFor(result.Diagnostics, "sequences.order_seq"), qt.Contains,
		"omitted from Atlas-compatible schema inspect output")
}

// withExtension returns db with the named extension as the owner's object
// beside the ones it already holds.
func withExtension(db *schemamodel.Database, name string, extension pgextension.DesiredExtension) *schemamodel.Database {
	objects := must.Must(db.FeatureObjects.With(must.Must(pgextension.DesiredObject(pgextension.Ref(name), extension))))
	db.FeatureObjects = objects
	db.FeatureCoverage = must.Must(pgextension.CompleteCoverage(schemaext.Desired))
	return db
}

// TestRenderInspectedForAtlasCLIOmitsAnExtensionNothingDependsOn is the control
// that keeps the provides-aware rule from collapsing into "never omit an
// extension", which would throw away what stokaro/ptah#1266 bought.
//
// The extension here supplies a full member list -- the same one that keeps the
// block alive two tests up -- and the document simply uses none of it. Widening
// the rule to keep any extension whose Provides is non-empty, or to keep
// extensions unconditionally, turns this red.
func TestRenderInspectedForAtlasCLIOmitsAnExtensionNothingDependsOn(t *testing.T) {
	c := qt.New(t)

	db := standaloneSequenceDatabase()
	db = withExtension(db, "isn", pgextension.DesiredExtension{Provides: []string{"ean13", "isbn", "isbn13", "issn", "upc"}})
	db.Fields = append(db.Fields, schemamodel.Field{
		StructName: "Order", Name: "label", Type: "text",
	})

	result, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Not(qt.Contains), "extension \"isn\"",
		qt.Commentf("nothing in the document uses anything isn supplies, so the block still goes"))
	c.Assert(diagnosticMessageFor(result.Diagnostics, "extensions.isn"), qt.Contains,
		"omitted from Atlas-compatible schema inspect output")
}

// TestRenderInspectedForAtlasCLIKeepsAnExtensionOnlyTheCatalogNames covers the
// dependency no identifier in the document carries.
//
// PostgreSQL prints an operator class only when it is not the default for the
// key's type on the access method, so with btree_gin installed
//
//	CREATE INDEX t_gin ON t USING gin (n int4_ops);   -- n is integer
//
// is stored, and rendered back, as `USING gin (n)`. The document then contains
// no token of btree_gin -- not its label, and not one of the 87 support
// functions its member list holds, none of which anything ever spells. The
// block was dropped at exit 0 and the pinned Atlas community binary v1.3.0
// refused the result: `create index "t_gin" to table: "t": pq: data type
// integer has no default operator class for access method "gin"`, exit 1.
// Ptah's own apply of the same document failed identically. Measured on
// PostgreSQL 17.10 (stokaro/ptah#1286).
//
// The second row is the same shape reaching the document through a constraint
// instead of an index. An exclusion constraint prints its operators, and prints
// an operator class only under the same not-the-default rule, so
// `EXCLUDE USING gist (room WITH =, during WITH &&)` over an integer column
// needs btree_gist and names nothing of it -- and the backing index is dropped
// from the entity model, so the requirement has to travel on the constraint or
// it is lost between the reader and here.
//
// Both rows are the case where nothing in the document names the extension,
// which is why both expect the catalog wording. The case where the class IS
// printed is
// TestRenderInspectedForAtlasCLIReportsAPrintedOperatorClassAsAName, and that
// one must not get this message.
func TestRenderInspectedForAtlasCLIKeepsAnExtensionOnlyTheCatalogNames(t *testing.T) {
	tests := []struct {
		name     string
		database func() *schemamodel.Database
		want     string
		wantPath string
	}{
		{
			name:     "a gin index resolves to an operator class the extension supplies",
			database: implicitOpclassIndexDatabase,
			want:     "extension \"btree_gin\"",
			wantPath: "extensions.btree_gin",
		},
		{
			name:     "an exclusion constraint's backing index resolves to it",
			database: implicitOpclassConstraintDatabase,
			want:     "extension \"btree_gist\"",
			wantPath: "extensions.btree_gist",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(test.database(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, test.want,
				qt.Commentf("the document cannot be materialized without this extension"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, test.wantPath), qt.Contains,
				"kept in Atlas-compatible schema inspect output because the catalog resolved an index or"+
					" constraint in this document to an operator class or access method it supplies",
				qt.Commentf("a dependency no word in the document carries cannot be reported as if it were named"))
		})
	}
}

// TestRenderInspectedForAtlasCLIReportsAPrintedOperatorClassAsAName is the row
// the catalog wording was false on.
//
// PostgreSQL prints an operator class exactly when it is NOT the default for the
// key's type on the access method, which is the same rule that hides btree_gin's
// class -- read the other way. A non-default class is printed, so it is in the
// document, and both rendering sites carry it: an index writes
// `ops = "gin_trgm_ops"` and an exclusion constraint writes
// `elements = "txt gist_trgm_ops WITH ="`. Measured on PostgreSQL 17.10 with
// pg_trgm installed, `CREATE INDEX w_trgm ON w USING gin (txt gin_trgm_ops)`
// comes back from the catalog spelled in full.
//
// The extension has to be kept -- omitted, the document failed to apply with
// `operator class "gin_trgm_ops" does not exist for access method "gin"` -- but
// it must be kept for the reason that is true. Reporting it as a dependency the
// document does not spell sent an operator looking for the absence of a word
// printed two lines above (stokaro/ptah#1286).
//
// Over the 45 extensions in the postgres:17 image there are 5 non-default
// extension-owned operator classes -- citext_pattern_ops, gin__int_ops,
// gist__intbig_ops, gin_trgm_ops, gist_trgm_ops -- and no pg_catalog class
// shares a name with any of them, so each survives the shadowed-name filter into
// Extension.Provides and the name scan can answer for all of them.
func TestRenderInspectedForAtlasCLIReportsAPrintedOperatorClassAsAName(t *testing.T) {
	tests := []struct {
		name      string
		database  func() *schemamodel.Database
		wantSpelt string
	}{
		{
			name:      "an index part prints the operator class",
			database:  printedOpclassIndexDatabase,
			wantSpelt: "ops = \"gin_trgm_ops\"",
		},
		{
			name:      "an exclusion constraint prints the operator class",
			database:  printedOpclassConstraintDatabase,
			wantSpelt: `elements = sql("txt gist_trgm_ops WITH =")`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(test.database(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, test.wantSpelt,
				qt.Commentf("the fixture is about a class the document does spell"))
			c.Assert(string(result.Data), qt.Contains, "extension \"pg_trgm\"",
				qt.Commentf("the document cannot be materialized without the extension supplying that class"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, "extensions.pg_trgm"), qt.Contains,
				"kept in Atlas-compatible schema inspect output because another object in this document"+
					" depends on it",
				qt.Commentf("a keep the reader can look up in the document is reported as one they can"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, "extensions.pg_trgm"), qt.Not(qt.Contains),
				"the catalog resolved",
				qt.Commentf("the catalog wording is for a dependency no name covers, and a name covers this one"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, "extensions.pg_trgm"), qt.Not(qt.Contains),
				"does not spell",
				qt.Commentf("the document spells the operator class this keep is about"))
		})
	}
}

// TestRenderInspectedForAtlasCLIOmitsAnExtensionNoIndexResolvesTo is the
// control the fix above is worthless without.
//
// It is the same extension, the same access method and the same rendered
// `type = "gin"`, differing from implicitOpclassIndexDatabase in exactly one
// operand: the key's type has a GIN operator class in core, so the catalog
// resolved the index to nothing. Measured on PostgreSQL 17.10 with btree_gin
// installed, `CREATE INDEX ON doc USING gin (body)` over jsonb and
// `USING gin (tsv)` over tsvector both report no extension at all, and the
// document round-trips at exit 0 through Ptah and through the pinned Atlas
// community binary v1.3.0 with no extension block.
//
// Answering "does this index say gin" instead of "what did this index resolve
// to" passes the rows above and fails here, which is the whole reason the
// decision is a catalog question. So does keeping every extension whose member
// list is non-empty.
func TestRenderInspectedForAtlasCLIOmitsAnExtensionNoIndexResolvesTo(t *testing.T) {
	c := qt.New(t)

	db := implicitOpclassIndexDatabase()
	db.Fields[1].Type = "jsonb"
	db.Indexes[0].Requires = nil

	result, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, "type = \"gin\"",
		qt.Commentf("the fixture must still carry the gin index the control is about"))
	c.Assert(string(result.Data), qt.Not(qt.Contains), "extension \"btree_gin\"",
		qt.Commentf("jsonb has a core GIN operator class, so this index does not need the extension"))
	c.Assert(diagnosticMessageFor(result.Diagnostics, "extensions.btree_gin"), qt.Contains,
		"omitted from Atlas-compatible schema inspect output")
}

// TestRenderInspectedForAtlasCLIOmitsAnExtensionOnlyAnOrphanObjectResolvesTo
// is the other half of the same control: carrying the edge is not the same as
// being in the document.
//
// renderTables drops an index or a constraint whose table this render does not
// write, reports it as an orphan, and emits nothing at all for it. A
// materialized view's index is that shape, and an ordinary one: PostgreSQL
// stores it in pg_index with its resolved operator classes, and a `materialized`
// block carries no index, so it can never be rendered. Measured on PostgreSQL
// 17.10,
//
//	CREATE EXTENSION btree_gin;
//	CREATE TABLE src (id integer PRIMARY KEY, n integer NOT NULL);
//	CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM src;
//	CREATE INDEX mv_gin ON mv USING gin (n int4_ops);
//
// inspects to a document with no index block anywhere. Keeping btree_gin for it
// contradicted the next line of the same stderr -- `index mv_gin: index cannot
// be rendered because the target table is absent from the exported schema` --
// and spent on nothing the only thing this suppression exists to produce: the
// pinned Atlas community binary v1.3.0 read the document at exit 1, `postgres:
// extensions are not supported by this version`, where the same document
// without the block is read at exit 0, and both applied at exit 0
// (stokaro/ptah#1286).
//
// Both arms are here because the collector and renderTables have to ask one
// question, not two: an arm with no test is where the next divergence lands.
func TestRenderInspectedForAtlasCLIOmitsAnExtensionOnlyAnOrphanObjectResolvesTo(t *testing.T) {
	tests := []struct {
		name       string
		database   func() *schemamodel.Database
		block      string
		blockPath  string
		absentName string
		orphanPath string
	}{
		{
			name:       "an index whose table this render does not write",
			database:   orphanOpclassIndexDatabase,
			block:      "extension \"btree_gin\"",
			blockPath:  "extensions.btree_gin",
			absentName: `index "mv_gin"`,
			orphanPath: "index mv_gin",
		},
		{
			name:       "a constraint whose table this render does not write",
			database:   orphanOpclassConstraintDatabase,
			block:      "extension \"btree_gist\"",
			blockPath:  "extensions.btree_gist",
			absentName: "booking_room_during_excl",
			orphanPath: "tables.public.booking.exclusions.booking_room_during_excl",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(test.database(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Not(qt.Contains), test.absentName,
				qt.Commentf("the object carrying the requirement is not in the document"))
			c.Assert(string(result.Data), qt.Not(qt.Contains), test.block,
				qt.Commentf("an extension kept for an object the document does not contain costs the whole file"))
			c.Assert(diagnosticMessageFor(result.Diagnostics, test.blockPath), qt.Contains,
				"omitted from Atlas-compatible schema inspect output")
			c.Assert(diagnosticMessageFor(result.Diagnostics, test.orphanPath), qt.Contains,
				"cannot be rendered because the target table is absent from the exported schema",
				qt.Commentf("the same render already reports that it wrote nothing for this object"))
		})
	}
}

// TestRenderInspectedForAtlasCLIOutputIsSelfConsistent is the invariant the
// whole reshape exists to hold: whatever the surface decides to omit, the
// document it emits still describes itself.
//
// The assertion is a real round trip rather than a re-run of the renderer's own
// reference scan: the output is parsed back by Ptah's HCL reader, and every
// sequence a column default calls nextval on must come back as a declared
// sequence. A document that omitted a referenced block parses into an IR whose
// table needs a sequence the IR does not have, which is exactly the state that
// made `ptah-compat schema inspect -u file://<its own output>` exit 1.
func TestRenderInspectedForAtlasCLIOutputIsSelfConsistent(t *testing.T) {
	tests := []struct {
		name     string
		database func() *schemamodel.Database
	}{
		{name: "one object of every construct", database: inspectedRichDatabase},
		{name: "a sequence behind a column default", database: sequenceBackedDefaultDatabase},
		{name: "a sequence nothing names", database: standaloneSequenceDatabase},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(test.database(), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})
			c.Assert(err, qt.IsNil)

			parsed, err := atlashcl.ParseWithOptions(t.Context(), result.Data, "compat.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil, qt.Commentf("Ptah cannot read its own compatibility output"))

			declared := make(map[string]bool)
			for _, sequence := range parsed.Sequences {
				declared[sequence.Name] = true
			}
			for _, field := range parsed.Fields {
				for _, named := range nextvalSequenceNames(field.DefaultExpr) {
					c.Assert(declared[named], qt.IsTrue,
						qt.Commentf("column %q defaults to a sequence the document does not declare", field.Name))
				}
			}
		})
	}
}

// diagnosticMessageFor returns the message reported for one diagnostic path, or
// the empty string when nothing was reported for it.
func diagnosticMessageFor(diagnostics []atlashclrender.Diagnostic, path string) string {
	for _, diagnostic := range diagnostics {
		if diagnostic.Path == path {
			return diagnostic.Message
		}
	}
	return ""
}

// nextvalSequenceNames extracts the sequence names a default expression calls
// nextval on. It reads the one shape a PostgreSQL catalog reports --
// `nextval('name'::regclass)` -- because that is the shape the round-trip
// assertion is about.
func nextvalSequenceNames(expr string) []string {
	var names []string
	rest := expr
	for {
		start := strings.Index(strings.ToLower(rest), "nextval('")
		if start < 0 {
			return names
		}
		rest = rest[start+len("nextval('"):]
		end := strings.Index(rest, "'")
		if end < 0 {
			return names
		}
		name := rest[:end]
		if dot := strings.LastIndex(name, "."); dot >= 0 {
			name = name[dot+1:]
		}
		names = append(names, name)
		rest = rest[end:]
	}
}

// sequenceBackedDefaultDatabase is the shape that forced the reference rule:
// a sequence, and a column whose default calls it.
func sequenceBackedDefaultDatabase() *schemamodel.Database {
	start := int64(1)
	return &schemamodel.Database{
		Sequences: []schemamodel.Sequence{{Name: "order_seq", AsType: "bigint", Start: &start}},
		Tables:    []schemamodel.Table{{StructName: "Order", Name: "orders", Schema: "public"}},
		Fields: []schemamodel.Field{{
			StructName:  "Order",
			Name:        "id",
			Type:        "integer",
			DefaultExpr: "nextval('order_seq'::regclass)",
		}},
	}
}

// standaloneSequenceDatabase is the same database with the reference removed,
// so a test can vary exactly one operand against sequenceBackedDefaultDatabase.
func standaloneSequenceDatabase() *schemamodel.Database {
	db := sequenceBackedDefaultDatabase()
	db.Fields[0].DefaultExpr = ""
	return db
}

// implicitOpclassIndexDatabase is the shape stokaro/ptah#1286 measured: an
// integer column, a GIN index over it, and btree_gin behind the operator class
// PostgreSQL chose and did not print.
//
// The member list is the real one, read from pg_depend on PostgreSQL 17.10.
// Every name in it is a GIN support function, and the shadowed-name filter has
// already removed the operator classes, whose names -- int4_ops and its 28
// siblings -- pg_catalog also supplies. So no document can name anything here,
// which is what makes the name scan the wrong instrument for this dependency.
func implicitOpclassIndexDatabase() *schemamodel.Database {
	return withExtension(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "public"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "integer", Primary: true},
			{StructName: "T", Name: "n", Type: "integer"},
		},
		Indexes: []schemamodel.Index{{
			StructName: "T",
			Name:       "t_gin",
			Fields:     []string{"n"},
			Type:       "gin",
			Requires:   []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gin"))},
		}},
	}, "btree_gin", pgextension.DesiredExtension{Provides: []string{"gin_btree_consistent", "gin_extract_query_int4", "gin_extract_value_int4"}})
}

// implicitOpclassConstraintDatabase is the same dependency arriving through an
// exclusion constraint: `EXCLUDE USING gist (room WITH =, during WITH &&)` over
// an integer column, which needs btree_gist for the integer half and prints
// only the operator.
func implicitOpclassConstraintDatabase() *schemamodel.Database {
	return withExtension(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Booking", Name: "booking", Schema: "public"}},
		Fields: []schemamodel.Field{
			{StructName: "Booking", Name: "id", Type: "integer", Primary: true},
			{StructName: "Booking", Name: "room", Type: "integer"},
			{StructName: "Booking", Name: "during", Type: "tsrange"},
		},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtable.ExclusionRef("public.booking", "booking_room_during_excl", identifier.ForDialect(platform.Postgres)),
			Value: &pgtable.DesiredExclusion{Exclusion: pgtable.Exclusion{
				UsingMethod: "gist", Elements: "room WITH =, during WITH &&",
				Dependencies: []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gist"))},
			}},
		})),
	}, "btree_gist", pgextension.DesiredExtension{Provides: []string{"gbt_int4_compress", "gbt_int4_consistent", "gbtreekey8"}})
}

// printedOpclassIndexDatabase is the same catalog edge on an index that DOES
// spell the operator class: pg_trgm's gin_trgm_ops on a text column.
//
// gin_trgm_ops is not the default GIN class for text -- text has no default one
// at all -- so PostgreSQL prints it, and the renderer writes it as `ops` on the
// index part. The member list is the real one read from pg_depend on PostgreSQL
// 17.10, trimmed to the entries that matter here: both operator classes are in
// it, because neither name is shadowed by a pg_catalog class.
//
// Requires is set as well, because the reader records the edge whether
// or not the class is printed. Both answers are therefore available for this
// fixture, which is exactly what makes it the test of which one is reported.
func printedOpclassIndexDatabase() *schemamodel.Database {
	return withExtension(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "W", Name: "w", Schema: "public"}},
		Fields: []schemamodel.Field{
			{StructName: "W", Name: "id", Type: "integer", Primary: true},
			{StructName: "W", Name: "txt", Type: "text"},
		},
		Indexes: []schemamodel.Index{{
			StructName: "W",
			Name:       "w_trgm",
			Type:       "gin",
			Parts:      []schemamodel.IndexPart{{Name: "txt", Operator: "gin_trgm_ops"}},
			Requires:   []objectidentity.ID{pgextension.Subject(pgextension.Ref("pg_trgm"))},
		}},
	}, "pg_trgm", pgextension.DesiredExtension{Provides: []string{"gin_trgm_ops", "gist_trgm_ops", "gtrgm", "show_trgm", "similarity"}})
}

// printedOpclassConstraintDatabase is the constraint arm of the same shape:
// `EXCLUDE USING gist (txt gist_trgm_ops WITH =)`, which pg_get_constraintdef
// prints with the class because gist_trgm_ops is not the default gist class for
// text either. The class lands in the rendered `elements` string.
func printedOpclassConstraintDatabase() *schemamodel.Database {
	return withExtension(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Y", Name: "y", Schema: "public"}},
		Fields: []schemamodel.Field{
			{StructName: "Y", Name: "id", Type: "integer", Primary: true},
			{StructName: "Y", Name: "txt", Type: "text"},
		},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtable.ExclusionRef("public.y", "y_txt_excl", identifier.ForDialect(platform.Postgres)),
			Value: &pgtable.DesiredExclusion{Exclusion: pgtable.Exclusion{
				UsingMethod: "gist", Elements: "txt gist_trgm_ops WITH =",
				Dependencies: []objectidentity.ID{pgextension.Subject(pgextension.Ref("pg_trgm"))},
			}},
		})),
	}, "pg_trgm", pgextension.DesiredExtension{Provides: []string{"gin_trgm_ops", "gist_trgm_ops", "gtrgm", "show_trgm", "similarity"}})
}

// orphanOpclassIndexDatabase is implicitOpclassIndexDatabase's dependency
// arriving on an object no table in this render owns: the index of a
// materialized view.
//
// The reader resolves a materialized view's index out of pg_index exactly like
// a table's, operator classes and all, so the edge is real. What it can never
// do is reach the document, because a `materialized` block carries no index and
// the view is not a table: renderTables finds nothing to write the index into
// and reports it as an orphan.
func orphanOpclassIndexDatabase() *schemamodel.Database {
	return withExtension(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Src", Name: "src", Schema: "public"}},
		Fields: []schemamodel.Field{
			{StructName: "Src", Name: "id", Type: "integer", Primary: true},
			{StructName: "Src", Name: "n", Type: "integer"},
		},
		MaterializedViews: []schemamodel.MaterializedView{{
			StructName: "Mv",
			Name:       "mv",
			Body:       "SELECT id, n FROM src",
		}},
		Indexes: []schemamodel.Index{{
			StructName: "Mv",
			Name:       "mv_gin",
			TableName:  "public.mv",
			Fields:     []string{"n"},
			Type:       "gin",
			Requires:   []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gin"))},
		}},
	}, "btree_gin", pgextension.DesiredExtension{Provides: []string{"gin_btree_consistent", "gin_extract_query_int4", "gin_extract_value_int4"}})
}

// orphanOpclassConstraintDatabase is the constraint arm of the same shape:
// implicitOpclassConstraintDatabase's exclusion constraint left hanging on a
// table this render does not write, with an unrelated table kept so the
// document is a document rather than a lone block.
//
// The owner block host reports the orphan. Dependency collection must follow
// the same decision so it does not retain an extension for an omitted block.
func orphanOpclassConstraintDatabase() *schemamodel.Database {
	db := implicitOpclassConstraintDatabase()
	db.Tables = []schemamodel.Table{{StructName: "Src", Name: "src", Schema: "public"}}
	db.Fields = []schemamodel.Field{
		{StructName: "Src", Name: "id", Type: "integer", Primary: true},
	}
	return db
}

// inspectedRichDatabase builds an IR carrying one object of every construct the
// inspected renderer emits a top-level block for, so a block that stops being
// rendered is visible rather than absent for want of an input.
//
// Nothing in it names the extension, the sequence or the policy, which is what
// makes it the fixture for the omission tests: those three go because they are
// unreferenced, not because of their block type alone.
func inspectedRichDatabase() *schemamodel.Database {
	start := int64(1)
	return withExtension(&schemamodel.Database{
		Sequences: []schemamodel.Sequence{{Name: "order_seq", AsType: "bigint", Start: &start}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "positive"), Value: &pgtype.DesiredDomain{BaseType: "integer"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "pair"),
				Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "", "intrange"), Value: &pgtype.DesiredRange{Subtype: "integer"}})),
		Enums:  []schemamodel.Enum{{Name: "status", Values: []string{"active", "inactive"}}},
		Roles:  []schemamodel.Role{{Name: "app_reader", Inherit: true}},
		Tables: []schemamodel.Table{{StructName: "Account", Name: "accounts", Schema: "public"}},
		Fields: []schemamodel.Field{{StructName: "Account", Name: "id", Type: "bigint"}},
		Functions: []schemamodel.Function{{
			Name:     "touch_accounts",
			Language: "plpgsql",
			Returns:  "trigger",
			Body:     "BEGIN RETURN NEW; END;",
		}, {
			// A procedure, so that the block the native surface owes its
			// reader is one this fixture actually produces (stokaro/ptah#2209).
			Name:     "reap_accounts",
			Kind:     schemamodel.FunctionKindProcedure,
			Language: "plpgsql",
			Body:     "BEGIN END;",
		}},
		Views:             []schemamodel.View{{Name: "active_accounts", Body: "SELECT id FROM accounts"}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: "account_counts", Body: "SELECT id FROM accounts"}},
		Triggers: []schemamodel.Trigger{{
			Name:   "accounts_touch",
			Table:  "accounts",
			Timing: "BEFORE",
			Event:  "UPDATE",
			Body:   "BEGIN RETURN NEW; END;",
		}},
		RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "accounts"}},
		RLSPolicies: []schemamodel.RLSPolicy{{
			Name:            "accounts_all",
			Table:           "accounts",
			PolicyFor:       "ALL",
			UsingExpression: "true",
		}},
		Grants: []schemamodel.Grant{{
			Role:       "app_reader",
			OnTable:    "accounts",
			Privileges: []string{"SELECT"},
		}},
		ManagedData: []schemamodel.ManagedData{{Table: "accounts", Keys: []string{"id"}, File: "accounts.csv"}},
	}, "pgcrypto", pgextension.DesiredExtension{Version: "1.3"})
}

// TestRenderInspectedForAtlasCLIKeepsTheSQLServerBlocks pins that the two
// blocks stokaro/ptah#1031 added ride the compatibility surface as well.
//
// The omission list is a list of REFUSALS, and there is none to add here. The
// pinned Atlas community binary v1.3.0 answers `sql/sqlclient: unknown driver
// "sqlserver"` for a SQL Server URL, so it reads no document of this dialect at
// all and has no verdict to mirror. On a dialect it does speak, the same
// measurement that produced this file's `wibble "x" {}` control was run again
// off an accepted sqlite base: appending `synonym "s_users" {…}` and
// `extended_property "MS_Description" {…}` each exits 0 with `-- Planned
// Changes:`, so an unmodelled top-level block is dropped and ignored.
//
// Omitting them would therefore cost the reader a description and buy nothing,
// which is the same test [TestRenderInspectedForAtlasCLIKeepsEverythingElse]
// applies to the twelve blocks it keeps.
func TestRenderInspectedForAtlasCLIKeepsTheSQLServerBlocks(t *testing.T) {
	for _, block := range []string{"synonym \"s_users\"", "extended_property \"MS_Label\""} {
		t.Run(block, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			result, err := atlashclrender.RenderInspectedForAtlasCLI(sqlServerObjects(), "dbo", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.SQLServer})

			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, block)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
		})
	}
}

func TestPartitionModifiersRetainTheirExtension(t *testing.T) {
	for _, part := range []pgtable.PartitionPart{{Name: "value", OperatorClass: "special_ops"}, {Name: "value", Collation: "special_collation"}, {Expr: "special_func(value)"}} {
		c := qt.New(t)
		db := schemamodel.Database{Tables: []schemamodel.Table{{Name: "words", StructName: "Words", Facets: must.Must(schemaext.NewFacets(&pgtable.DesiredPartition{Type: "RANGE", Parts: []pgtable.PartitionPart{part}}))}}, Fields: []schemamodel.Field{{StructName: "Words", Name: "value", Type: "text"}}}
		db = *withExtension(&db, "special", pgextension.DesiredExtension{Provides: []string{"special_ops", "special_collation", "special_func"}})
		result, err := atlashclrender.RenderInspectedForAtlasCLI(&db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})
		c.Assert(err, qt.IsNil)
		c.Assert(string(result.Data), qt.Contains, `extension "special"`)
	}
}

func TestInspectRetainsDependenciesOfUserTypes(t *testing.T) {
	for _, test := range []struct {
		name   string
		object schemaext.Object
		want   string
	}{
		{"domain", schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "email"), Value: &pgtype.DesiredDomain{BaseType: "citext"}}, `extension "citext"`},
		{"domain default", schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "number"), Value: &pgtype.DesiredDomain{BaseType: "bigint", DefaultExpr: "nextval('order_seq')"}}, `sequence "order_seq"`},
		{"domain check", schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "label"), Value: &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE::citext <> 'test'"}}}}, `extension "citext"`},
		{"composite", schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "pair"), Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "citext"}}}}, `extension "citext"`},
		{"range", schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "", "span"), Value: &pgtype.DesiredRange{Subtype: "citext"}}, `extension "citext"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := withExtension(standaloneSequenceDatabase(), "citext", pgextension.DesiredExtension{Provides: []string{"citext"}})
			db.FeatureObjects = must.Must(db.FeatureObjects.With(test.object))
			result, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})
			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, test.want)
		})
	}
}

func TestInspectRetainsNamedSequences(t *testing.T) {
	for _, name := range []string{"order-seq", "größe_seq"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := sequenceBackedDefaultDatabase()
			db.Sequences[0].Name = name
			db.Fields[0].DefaultExpr = `nextval('"` + name + `"'::regclass)`
			result, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres})
			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, `sequence "`+name+`"`)
		})
	}
}
