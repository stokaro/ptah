package coverage_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
)

// TestZeroSetDescribesEverything is the floor the whole design rests on: a
// description that says nothing about its own limits is fully authoritative, so
// adding coverage to the IR changes no plan for any schema file anyone has
// already written.
func TestZeroSetDescribesEverything(t *testing.T) {
	c := qt.New(t)

	var set coverage.Set

	c.Assert(set.IsZero(), qt.IsTrue)
	c.Assert(set.Describes(coverage.Extension, "pgcrypto"), qt.IsTrue)
	c.Assert(set.Describes(coverage.Role, "admin_user"), qt.IsTrue)
	c.Assert(set.DescribesSchema("extra"), qt.IsTrue)
	c.Assert(set.DescribesIn(coverage.Sequence, "extra", "extra.order_seq"), qt.IsTrue)
}

// mergedPolicyAndAdminUser is one description assembled from two, so the rows
// below can ask what a merge kept from each half.
var mergedPolicyAndAdminUser = coverage.Set{}.WithKind(coverage.Policy).
	Merge(coverage.Set{}.WithObject(coverage.Role, "admin_user"))

// TestSetDescribes asks one question per row. Both answers are load-bearing:
// false is the record doing its job, and true is the authority the record must
// not widen past, which is the direction that turns an unread object into a
// removal.
func TestSetDescribes(t *testing.T) {
	tests := []struct {
		name  string
		set   coverage.Set
		kind  coverage.Kind
		names []string
		want  bool
	}{
		{
			name:  "a whole undescribed kind hides every object of it",
			set:   coverage.Set{}.WithKind(coverage.Extension),
			kind:  coverage.Extension,
			names: []string{"pgcrypto"},
			want:  false,
		},
		{
			name:  "a whole undescribed kind hides an object nobody named",
			set:   coverage.Set{}.WithKind(coverage.Extension),
			kind:  coverage.Extension,
			names: []string{"postgis"},
			want:  false,
		},
		{
			name:  "an undescribed kind leaves every other kind authoritative",
			set:   coverage.Set{}.WithKind(coverage.Extension),
			kind:  coverage.Sequence,
			names: []string{"order_seq"},
			want:  true,
		},
		{
			// The same name under a different kind: the record is keyed on both.
			name:  "an undescribed kind does not hide that name under another kind",
			set:   coverage.Set{}.WithKind(coverage.Extension),
			kind:  coverage.Role,
			names: []string{"pgcrypto"},
			want:  true,
		},
		{
			name:  "an undescribed object hides itself",
			set:   coverage.Set{}.WithObject(coverage.Role, "admin_user"),
			kind:  coverage.Role,
			names: []string{"admin_user"},
			want:  false,
		},
		{
			name:  "an undescribed object hides only itself",
			set:   coverage.Set{}.WithObject(coverage.Role, "admin_user"),
			kind:  coverage.Role,
			names: []string{"app_user"},
			want:  true,
		},
		{
			name:  "any offered spelling of an undescribed object matches",
			set:   coverage.Set{}.WithObject(coverage.Sequence, "extra.order_seq"),
			kind:  coverage.Sequence,
			names: []string{"extra.order_seq", "order_seq"},
			want:  false,
		},
		{
			name:  "a spelling the record does not carry stays authoritative",
			set:   coverage.Set{}.WithObject(coverage.Sequence, "extra.order_seq"),
			kind:  coverage.Sequence,
			names: []string{"order_seq"},
			want:  true,
		},
		{
			name:  "matching is case-insensitive, as unquoted identifiers are",
			set:   coverage.Set{}.WithObject(coverage.Extension, "PgCrypto"),
			kind:  coverage.Extension,
			names: []string{"pgcrypto"},
			want:  false,
		},
		{
			name:  "merging keeps the kind the first half undescribed",
			set:   mergedPolicyAndAdminUser,
			kind:  coverage.Policy,
			names: []string{"p"},
			want:  false,
		},
		{
			name:  "merging keeps the object the second half undescribed",
			set:   mergedPolicyAndAdminUser,
			kind:  coverage.Role,
			names: []string{"admin_user"},
			want:  false,
		},
		{
			name:  "merging widens nothing beyond what its halves named",
			set:   mergedPolicyAndAdminUser,
			kind:  coverage.Extension,
			names: []string{"pgcrypto"},
			want:  true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.set.Describes(test.kind, test.names...), qt.Equals, test.want)
		})
	}
}

// TestSetDescribesSchemaHidesTheSchemaItself is the first half of what an
// undescribed schema costs: the schema's own absence stops being authoritative.
// The second half -- everything owned by it -- is TestSetDescribesIn.
func TestSetDescribesSchemaHidesTheSchemaItself(t *testing.T) {
	c := qt.New(t)

	set := coverage.Set{}.WithObject(coverage.Schema, "extra")

	c.Assert(set.DescribesSchema("extra"), qt.IsFalse)
	c.Assert(set.DescribesSchema("public"), qt.IsTrue)
}

// TestSetDescribesIn pins the owning-schema rule: an object in a schema nobody
// read is not described whatever its own kind says.
func TestSetDescribesIn(t *testing.T) {
	tests := []struct {
		name   string
		set    coverage.Set
		kind   coverage.Kind
		schema string
		names  []string
		want   bool
	}{
		{
			name:   "an undescribed schema hides everything in it",
			set:    coverage.Set{}.WithObject(coverage.Schema, "extra"),
			kind:   coverage.Sequence,
			schema: "extra",
			names:  []string{"extra.order_seq"},
			want:   false,
		},
		{
			name:   "an undescribed schema hides nothing in another schema",
			set:    coverage.Set{}.WithObject(coverage.Schema, "extra"),
			kind:   coverage.Sequence,
			schema: "public",
			names:  []string{"public.order_seq"},
			want:   true,
		},
		{
			name:   "an object with no owning schema is not hidden by a schema record",
			set:    coverage.Set{}.WithObject(coverage.Schema, "extra"),
			kind:   coverage.Extension,
			schema: "",
			names:  []string{"pgcrypto"},
			want:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.set.DescribesIn(test.kind, test.schema, test.names...), qt.Equals, test.want)
		})
	}
}

// TestNormalizeIsDeterministic pins the ordering the serialized form depends on.
// The record rides in a generated document, and a document whose bytes depend on
// map or insertion order is one nobody can diff.
func TestNormalizeIsDeterministic(t *testing.T) {
	c := qt.New(t)

	set := coverage.Set{
		Objects: []coverage.Object{
			{Kind: coverage.Sequence},
			{Kind: coverage.Extension},
			{Kind: coverage.Sequence},
			{Kind: coverage.Schema, Name: "extra"},
			{Kind: coverage.Role, Name: "b"},
			{Kind: coverage.Role, Name: "a"},
			{Kind: coverage.Role, Name: "b"},
			{Kind: coverage.Role, Name: "a", Reason: coverage.NotInspected},
			{Kind: coverage.Role, Name: "a", Reason: coverage.NotInspected, Provenance: coverage.Observed},
			{Kind: coverage.Role, Name: "a", Reason: coverage.OutsideScope},
			{Kind: coverage.Role},
		},
	}.Normalize()

	// A whole-kind record sorts before the named records of its kind, and two
	// records differing only in reason or provenance are two records: both are
	// true, and collapsing them would pick one explanation to print and discard
	// the other.
	c.Assert(set.Objects, qt.DeepEquals, []coverage.Object{
		{Kind: coverage.Extension},
		{Kind: coverage.Role},
		{Kind: coverage.Role, Name: "a"},
		{Kind: coverage.Role, Name: "a", Reason: coverage.NotInspected},
		{Kind: coverage.Role, Name: "a", Reason: coverage.NotInspected, Provenance: coverage.Observed},
		{Kind: coverage.Role, Name: "a", Reason: coverage.OutsideScope},
		{Kind: coverage.Role, Name: "b"},
		{Kind: coverage.Schema, Name: "extra"},
		{Kind: coverage.Sequence},
	})
}

func TestDirectivesRoundTrip_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		set  coverage.Set
		want []string
	}{
		{
			name: "a whole kind",
			set:  coverage.Set{}.WithKind(coverage.Extension),
			want: []string{"ptah:not-described extension"},
		},
		{
			name: "one object, quoted",
			set:  coverage.Set{}.WithObject(coverage.Schema, "extra"),
			want: []string{`ptah:not-described schema "extra"`},
		},
		{
			name: "records sorted by kind, whole kinds before named objects",
			set: coverage.Set{}.
				WithKind(coverage.Sequence, coverage.Extension).
				WithObject(coverage.Schema, "extra"),
			want: []string{
				"ptah:not-described extension",
				`ptah:not-described schema "extra"`,
				"ptah:not-described sequence",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.set.Directives(), qt.DeepEquals, test.want)

			// The directive lines are the only channel between the process that
			// renders a document and the process that reads it back, so what
			// they encode has to survive being written and read again.
			var document strings.Builder
			for _, directive := range test.set.Directives() {
				fmt.Fprintf(&document, "// %s\n", directive)
			}
			decoded, err := coverage.DecodeHeader(document.String(), coverage.Vocabulary{}, nil)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, test.set)
		})
	}
}

// TestDirectivesRoundTripAdversarialNames pins the writer against the reader
// over every name shape a quoted identifier is allowed to have.
//
// The first row is the defect this test exists for: the name was written with
// strconv.Quote and read back with strings.Fields, which splits on whitespace
// and knows nothing about quotes. `schema "extra reports"` went out as two
// tokens and came back as three, so Ptah refused a header Ptah had just
// written, and every legal identifier containing a space was unrepresentable
// (stokaro/ptah#1276). A newline, a tab and a control character are here for
// the other half of the contract: the encoding is line-based, so a name must
// never be able to end its own comment.
func TestDirectivesRoundTripAdversarialNames(t *testing.T) {
	tests := []struct {
		name  string
		given string
		want  string
	}{
		{name: "embedded space", given: "extra reports", want: "extra reports"},
		{name: "several embedded spaces", given: "a  b   c", want: "a  b   c"},
		{name: "embedded double quote", given: `we"ird`, want: `we"ird`},
		{name: "embedded backslash", given: `back\slash`, want: `back\slash`},
		{name: "backslash before a quote", given: `back\"both`, want: `back\"both`},
		{name: "embedded newline", given: "two\nlines", want: "two\nlines"},
		{name: "embedded tab", given: "two\ttabs", want: "two\ttabs"},
		{name: "embedded carriage return", given: "two\rparts", want: "two\rparts"},
		{name: "unicode", given: "naïve schéma", want: "naïve schéma"},
		{name: "non-breaking space", given: "a\u00a0b", want: "a\u00a0b"},
		{name: "the directive marker as a name", given: "ptah:not-described", want: "ptah:not-described"},
		{name: "a comment prefix as a name", given: "// -- #", want: "// -- #"},
		{name: "surrounding whitespace is trimmed", given: "  padded  ", want: "padded"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			set := coverage.Set{}.WithObject(coverage.Schema, test.given)

			directives := set.Directives()
			c.Assert(directives, qt.HasLen, 1)

			// A directive is one line of a comment header. A name that could
			// break out of its line would end the header early, and every
			// record after it would be read as file content.
			c.Assert(directives[0], qt.Not(qt.Contains), "\n")
			c.Assert(directives[0], qt.Not(qt.Contains), "\r")

			decoded, err := coverage.DecodeHeader("// "+directives[0]+"\n", coverage.Vocabulary{}, nil)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded.Objects, qt.DeepEquals, []coverage.Object{
				{Kind: coverage.Schema, Name: test.want},
			})
			c.Assert(decoded, qt.DeepEquals, set)

			// The point of the round trip: what came back still protects the
			// object the writer meant to protect.
			c.Assert(decoded.DescribesSchema(test.want), qt.IsFalse)
			c.Assert(decoded.DescribesSchema("something else"), qt.IsTrue)
		})
	}
}

// TestDirectivesNeverWriteALineDecodeRefuses is the contract the empty name sits
// on. A record naming nothing cannot be serialized -- DecodeHeader refuses an
// empty quoted name deliberately, so a hand-edited document cannot smuggle one
// in -- and dropping it would widen what the description claims to cover, which
// is the destructive direction. It is promoted to a record about the whole kind:
// the conservative superset, written into the document where a reader can see
// it.
func TestDirectivesNeverWriteALineDecodeRefuses(t *testing.T) {
	tests := []struct {
		name string
		set  coverage.Set
	}{
		{
			name: "an empty name",
			set:  coverage.Set{}.WithObject(coverage.Schema, ""),
		},
		{
			name: "a name that is only whitespace",
			set:  coverage.Set{}.WithObject(coverage.Extension, " \t "),
		},
		{
			name: "a nameless object in a hand-built set",
			set:  coverage.Set{Objects: []coverage.Object{{Kind: coverage.Sequence}}}.Normalize(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var document strings.Builder
			for _, directive := range test.set.Directives() {
				fmt.Fprintf(&document, "// %s\n", directive)
			}

			decoded, err := coverage.DecodeHeader(document.String(), coverage.Vocabulary{}, nil)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, test.set)
			c.Assert(decoded.Objects, qt.HasLen, 1)
			c.Assert(decoded.Objects[0].WholeKind(), qt.IsTrue)
		})
	}
}

func TestDecodeHeader_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     coverage.Set
	}{
		{
			name:     "no directives at all is full authority",
			document: "// Code generated by ptah; DO NOT EDIT.\n\nschema \"public\" {\n}\n",
			want:     coverage.Set{},
		},
		{
			name: "every comment spelling a schema document can use",
			document: "// ptah:not-described extension\n" +
				"# ptah:not-described policy\n" +
				"-- ptah:not-described sequence\n" +
				"schema \"public\" {}\n",
			want: coverage.Set{}.WithKind(coverage.Extension, coverage.Policy, coverage.Sequence),
		},
		{
			name: "blank lines inside the header do not end it",
			document: "// Code generated by ptah; DO NOT EDIT.\n" +
				"\n" +
				"// ptah:not-described extension\n" +
				"\n" +
				"schema \"public\" {}\n",
			want: coverage.Set{}.WithKind(coverage.Extension),
		},
		{
			name: "a directive inside a block comment is ordinary comment text",
			document: "/* header\n-- ptah:not-described extension\n*/\n" +
				"-- ptah:not-described sequence\nCREATE TABLE t (id INT);",
			want: coverage.Set{}.WithKind(coverage.Sequence),
		},
		{
			name: "a MySQL executable comment ends the header",
			document: "/*!80000 CREATE TABLE t (id INT) */;\n" +
				"-- ptah:not-described extension\n",
			want: coverage.Set{},
		},
		{
			name: "a directive below the first content line is not a directive",
			document: "schema \"public\" {}\n" +
				"// ptah:not-described extension\n",
			want: coverage.Set{},
		},
		{
			// A line inside a heredoc can begin with anything, including this
			// marker. It is not a comment and it is not in the header, and
			// either test alone would let it through: a decoder that accepted
			// any line starting with the marker would read it, and so would one
			// that scanned every comment in the file rather than stopping.
			name: "a directive inside a multi-line value is not a directive",
			document: "// Code generated by ptah; DO NOT EDIT.\n\n" +
				"table \"t\" {\n  comment = <<-EOT\nptah:not-described extension\nEOT\n}\n",
			want: coverage.Set{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := coverage.DecodeHeader(test.document, coverage.Vocabulary{}, nil)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestDecodeHeader_FailurePath pins that a directive this build cannot read is
// refused rather than passed over. Passing over it is the failure this package
// exists to prevent: an unread record reads as no record, and the absence it was
// protecting becomes a removal.
func TestDecodeHeader_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "unknown kind",
			document: "// ptah:not-described publication\n",
			wantErr: `unknown coverage kind "publication": valid kinds are composite, domain, extension, grant, index, materialized_view, ` +
				`materialized_view_options, object_owner, policy, role, role_membership, routine, schema, sequence, trigger, view`,
		},
		{
			name:     "no kind",
			document: "// ptah:not-described\n",
			wantErr:  `malformed ptah:not-described directive "ptah:not-described": expected a kind, optional reason= and provenance= attributes, and an optional quoted name`,
		},
		{
			// The name is decoded from the whole remainder of the line, so a
			// second quoted token is trailing garbage inside the name rather
			// than an extra whitespace-delimited field. strconv.Unquote refuses
			// it, which is what keeps the grammar one kind plus at most one
			// name now that a name may itself contain spaces.
			name:     "trailing text after the name",
			document: `// ptah:not-described schema "extra" "more"` + "\n",
			wantErr:  `malformed ptah:not-described directive .*: name must be a quoted string`,
		},
		{
			name:     "unterminated quote",
			document: `// ptah:not-described schema "extra` + "\n",
			wantErr:  `malformed ptah:not-described directive .*: name must be a quoted string`,
		},
		{
			name:     "a back-quoted name is not a spelling this package writes",
			document: "// ptah:not-described schema `extra`\n",
			wantErr:  "malformed ptah:not-described directive .*: \"`extra`\" is neither a reason= or provenance= attribute nor a quoted name",
		},
		{
			name:     "unquoted name",
			document: "// ptah:not-described schema extra\n",
			wantErr:  `malformed ptah:not-described directive "ptah:not-described schema extra": "extra" is neither a reason= or provenance= attribute nor a quoted name`,
		},
		{
			name:     "empty name",
			document: `// ptah:not-described schema ""` + "\n",
			wantErr:  `malformed ptah:not-described directive .*: name must not be empty`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := coverage.DecodeHeader(test.document, coverage.Vocabulary{}, nil)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got.IsZero(), qt.IsTrue)
		})
	}
}

func TestParseKind_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := coverage.ParseKind("table")
	c.Assert(err, qt.ErrorMatches, `unknown coverage kind "table": valid kinds are .*`)
	c.Assert(got, qt.Equals, coverage.Kind(""))
}
