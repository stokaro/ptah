package schemaviz_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaviz"
)

func TestRenderMermaidWithColumnsAndRelationships(t *testing.T) {
	c := qt.New(t)

	output, err := schemaviz.Render(sampleDatabase(), schemaviz.Options{
		Format:         schemaviz.FormatMermaid,
		IncludeColumns: true,
	})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(text, qt.Contains, "erDiagram\n")
	c.Assert(text, qt.Contains, "  users {\n")
	c.Assert(text, qt.Contains, "    SERIAL id PK\n")
	c.Assert(text, qt.Contains, "    INTEGER author_id FK\n")
	c.Assert(text, qt.Contains, `  users ||--o{ posts : "fk_posts_author"`)
	c.Assert(text, qt.Contains, `  users ||--o{ audit_logs : "fk_audit_logs_user_id"`)
}

func TestRenderDOTExcludesTablesAndRelationships(t *testing.T) {
	c := qt.New(t)

	output, err := schemaviz.Render(sampleDatabase(), schemaviz.Options{
		Format:         schemaviz.FormatDOT,
		IncludeColumns: true,
		ExcludeTables:  []string{"audit_logs"},
		Theme:          schemaviz.ThemeDark,
	})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(text, qt.Contains, "digraph ptah_schema")
	c.Assert(text, qt.Contains, "bgcolor=\"#111827\"")
	c.Assert(text, qt.Contains, `"posts" -> "users" [label="fk_posts_author"]`)
	c.Assert(text, qt.Not(qt.Contains), "audit_logs")
}

func TestRenderDeduplicatesConcreteFieldsAndRelationships(t *testing.T) {
	c := qt.New(t)
	db := sampleDatabase()
	db.Fields = append(db.Fields,
		schemamodel.Field{StructName: "Post", Name: "author_id", Type: "INTEGER", Foreign: "users(id)", ForeignKeyName: "fk_posts_author"},
	)
	db.Constraints = append(db.Constraints, schemamodel.Constraint{
		StructName:    "Post",
		Name:          "fk_posts_author",
		Type:          "FOREIGN KEY",
		Columns:       []string{"author_id"},
		ForeignTable:  "users",
		ForeignColumn: "id",
	})

	output, err := schemaviz.Render(db, schemaviz.Options{
		Format:         schemaviz.FormatMermaid,
		IncludeColumns: true,
	})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(strings.Count(text, "    INTEGER author_id FK\n"), qt.Equals, 1)
	c.Assert(strings.Count(text, `  users ||--o{ posts : "fk_posts_author"`), qt.Equals, 1)
}

func TestRenderMermaidAvoidsSanitizedNameCollisions(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "AuthUser", Schema: "auth", Name: "users"},
			{StructName: "AuditUser", Name: "auth_users"},
			{StructName: "ArchiveUser", Name: "auth_users_2"},
		},
		Fields: []schemamodel.Field{
			{StructName: "AuthUser", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "AuditUser", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "AuditUser", Name: "user_id", Type: "INTEGER", Foreign: "auth.users(id)"},
			{StructName: "ArchiveUser", Name: "id", Type: "SERIAL", Primary: true},
		},
	}

	output, err := schemaviz.Render(db, schemaviz.Options{Format: schemaviz.FormatMermaid})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(strings.Count(text, "  auth_users_3[\"auth.users\"] {\n"), qt.Equals, 1)
	c.Assert(strings.Count(text, "  auth_users {\n"), qt.Equals, 1)
	c.Assert(strings.Count(text, "  auth_users_2 {\n"), qt.Equals, 1)
	c.Assert(text, qt.Contains, `  auth_users_3 ||--o{ auth_users : "fk_auth_users_user_id"`)
}

func TestRenderDOTPreservesStructuralTableIdentity(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Qualified", Schema: "tenant", Name: "data"},
			{StructName: "Literal", Name: "tenant.data"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Qualified", Name: "id", Type: "INTEGER"},
			{StructName: "Literal", Name: "id", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{
			{
				StructName:    "Qualified",
				Name:          "qualified_to_literal",
				Type:          "FOREIGN KEY",
				Table:         "tenant.data",
				Columns:       []string{"id"},
				ForeignTable:  `"tenant.data"`,
				ForeignColumn: "id",
			},
			{
				StructName:    "Literal",
				Name:          "literal_to_qualified",
				Type:          "FOREIGN KEY",
				Table:         `"tenant.data"`,
				Columns:       []string{"id"},
				ForeignTable:  "tenant.data",
				ForeignColumn: "id",
			},
		},
	}

	output, err := schemaviz.Render(db, schemaviz.Options{Format: schemaviz.FormatDOT})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(text, qt.Contains, `  "tenant.data" -> "\"tenant.data\"" [label="qualified_to_literal"];`)
	c.Assert(text, qt.Contains, `  "\"tenant.data\"" -> "tenant.data" [label="literal_to_qualified"];`)
}

func TestRenderDOTUnqualifiedExclusionDoesNotHideLiteralDotTable(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Qualified", Schema: "tenant", Name: "data"},
			{StructName: "Literal", Name: "tenant.data"},
		},
	}

	output, err := schemaviz.Render(db, schemaviz.Options{
		Format:        schemaviz.FormatDOT,
		ExcludeTables: []string{"data"},
	})

	c.Assert(err, qt.IsNil)
	text := string(output)
	c.Assert(text, qt.Contains, `  "\"tenant.data\"" [label=<`)
	c.Assert(text, qt.Not(qt.Contains), `  "tenant.data" [label=<`)
}

func TestRenderRejectsBadOptions(t *testing.T) {
	c := qt.New(t)

	_, err := schemaviz.Render(sampleDatabase(), schemaviz.Options{Format: "json"})
	c.Assert(err, qt.ErrorMatches, `unsupported visualization format "json": expected dot or mermaid`)

	_, err = schemaviz.Render(sampleDatabase(), schemaviz.Options{Format: schemaviz.FormatDOT, Theme: "sepia"})
	c.Assert(err, qt.ErrorMatches, `unsupported visualization theme "sepia": expected light or dark`)
}

func sampleDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users"},
			{StructName: "Post", Name: "posts"},
			{StructName: "AuditLog", Name: "audit_logs"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "User", Name: "email", Type: "TEXT"},
			{StructName: "Post", Name: "id", Type: "SERIAL", Primary: true},
			{
				StructName:     "Post",
				Name:           "author_id",
				Type:           "INTEGER",
				Foreign:        "users(id)",
				ForeignKeyName: "fk_posts_author",
			},
			{StructName: "AuditLog", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "AuditLog", Name: "user_id", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:    "AuditLog",
			Type:          "FOREIGN KEY",
			Columns:       []string{"user_id"},
			ForeignTable:  "users",
			ForeignColumn: "id",
		}},
	}
}

// TestRender_AnnotationsMarkTheNodeTheyBelongTo pins what an annotated diagram
// carries in each format.
//
// DOT can draw a marked node: the border takes the severity's color and a row
// names the codes. Mermaid's erDiagram has neither per-entity styling nor a
// display name, so the annotation is written as a comment beside the entity --
// present in the file rather than dropped, which is the honest answer for a
// format that cannot draw it (stokaro/ptah#1035).
func TestRender_AnnotationsMarkTheNodeTheyBelongTo(t *testing.T) {
	tests := []struct {
		name   string
		format string
		// wantContains is what a marked diagram has to carry.
		wantContains []string
		// wantMissing is what an UNMARKED node must not acquire, which is what
		// separates marking one node from marking the diagram.
		wantMissing []string
	}{
		{
			name:   "dot draws the mark on the node",
			format: schemaviz.FormatDOT,
			wantContains: []string{
				// The TABLE tag, not the FONT one: the border is what a reader
				// sees before reading anything, and `COLOR="..."` alone matches
				// the row's font color too -- so an assertion on it would pass
				// with the border left at its ordinary gray.
				`CELLPADDING="6" COLOR="#b45309"`,
				"warning: PRV03",
				"routine escalate: info PRV02",
			},
			wantMissing: []string{"posts</B></FONT></TD></TR>\n      <TR><TD ALIGN=\"LEFT\""},
		},
		{
			name:   "mermaid writes it beside the entity",
			format: schemaviz.FormatMermaid,
			wantContains: []string{
				"%% users: warning PRV03",
				"%% routine escalate: info PRV02",
			},
			wantMissing: []string{"%% posts:"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			output, err := schemaviz.Render(sampleDatabase(), schemaviz.Options{
				Format: test.format,
				Annotations: map[string]schemaviz.Annotation{
					"users": {Severity: schemaviz.SeverityWarning, Labels: []string{"PRV03"}},
				},
				Unattached: []string{"routine escalate: info PRV02"},
			})

			c.Assert(err, qt.IsNil)
			for _, want := range test.wantContains {
				c.Assert(string(output), qt.Contains, want)
			}
			for _, missing := range test.wantMissing {
				c.Assert(string(output), qt.Not(qt.Contains), missing)
			}
		})
	}
}

// TestRender_WithoutAnnotationsIsByteIdentical is the control.
//
// Annotations are opt-in, so every diagram rendered before they existed has to
// render the same bytes now. A renderer that marked nothing but still moved a
// color or a row would break every caller comparing its output.
func TestRender_WithoutAnnotationsIsByteIdentical(t *testing.T) {
	tests := []struct{ name, format string }{
		{name: "dot", format: schemaviz.FormatDOT},
		{name: "mermaid", format: schemaviz.FormatMermaid},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plain, plainErr := schemaviz.Render(sampleDatabase(), schemaviz.Options{Format: test.format})
			empty, emptyErr := schemaviz.Render(sampleDatabase(), schemaviz.Options{
				Format:      test.format,
				Annotations: make(map[string]schemaviz.Annotation),
				Unattached:  make([]string, 0),
			})

			c.Assert(plainErr, qt.IsNil)
			c.Assert(emptyErr, qt.IsNil)
			c.Assert(string(empty), qt.Equals, string(plain))
			c.Assert(string(plain), qt.Not(qt.Contains), "%%")
		})
	}
}

// tableKeyDatabase declares its keys on the tables: a composite primary key, a
// composite foreign key, and a foreign key over one column.
func tableKeyDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parent", PrimaryKey: []string{"a", "b"}},
			{StructName: "User", Name: "users"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "a", Type: "integer"},
			{StructName: "Parent", Name: "b", Type: "integer"},
			{StructName: "Parent", Name: "note", Type: "text"},
			{StructName: "User", Name: "id", Type: "integer", Primary: true},
			{StructName: "User", Name: "pa", Type: "integer"},
			{StructName: "User", Name: "pb", Type: "integer"},
			{StructName: "User", Name: "boss", Type: "integer"},
		},
		Constraints: []schemamodel.Constraint{
			{
				StructName: "User", Table: "users", Name: "fk_p", Type: "FOREIGN KEY",
				Columns: []string{"pa", "pb"}, ForeignTable: "parent", ForeignColumns: []string{"a", "b"},
			},
			{
				StructName: "User", Table: "users", Name: "fk_boss", Type: "FOREIGN KEY",
				Columns: []string{"boss"}, ForeignTable: "users", ForeignColumn: "id",
			},
			{StructName: "Parent", Table: "parent", Name: "uq_note", Type: "UNIQUE", Columns: []string{"note"}},
		},
	}
}

func TestRender_MarksKeysDeclaredOnTheTable(t *testing.T) {
	tests := []struct {
		name, format string
		want         []string
	}{
		{
			name: "mermaid", format: schemaviz.FormatMermaid,
			want: []string{
				"    integer a PK\n", "    integer b PK\n", "    text note\n",
				"    integer id PK\n", "    integer pa FK\n", "    integer pb FK\n", "    integer boss FK\n",
			},
		},
		{
			name: "dot", format: schemaviz.FormatDOT,
			want: []string{
				">a : integer PK<", ">b : integer PK<", ">note : text<",
				">id : integer PK<", ">pa : integer FK<", ">pb : integer FK<", ">boss : integer FK<",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			output, err := schemaviz.Render(tableKeyDatabase(), schemaviz.Options{Format: test.format, IncludeColumns: true})

			c.Assert(err, qt.IsNil)
			for _, want := range test.want {
				c.Assert(string(output), qt.Contains, want)
			}
		})
	}
}

// The expected documents render with Mermaid 13 and show the names on the left
// as they are. A name with a character Mermaid gives a meaning to is written
// with numeric entities.
func TestRender_MermaidKeepsTheNamesItCannotWrite(t *testing.T) {
	tests := []struct{ name, table, column, want string }{
		{
			name: "plain names stay bare", table: "order_items", column: "order_id",
			want: "  order_items {\n    int order_id\n  }\n",
		},
		{
			name: "Cyrillic", table: "заказы", column: "имя",
			want: "  ______[\"заказы\"] {\n    int ___ \"имя\"\n  }\n",
		},
		{
			name: "accents and punctuation", table: "stra-ße", column: "a b.c",
			want: "  stra__e[\"stra-ße\"] {\n    int a_b_c \"a b.c\"\n  }\n",
		},
		{
			name: "characters with a meaning in Mermaid", table: "a%b<i>&c*d*", column: `q\r#1;_x_y`,
			want: "  a_b_i__c_d_[\"a#37;b#60;i#62;#38;c#42;d#42;\"] {\n" +
				"    int q_r_1__x_y \"q#92;r#35;1#59;#95;x_y\"\n  }\n",
		},
		{
			name: "words of the grammar", table: "Class", column: "PK",
			want: "  Class_[\"Class\"] {\n    int PK_ \"PK\"\n  }\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			output, err := schemaviz.Render(&schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: test.table}},
				Fields: []schemamodel.Field{{StructName: "T", Name: test.column, Type: "int"}},
			}, schemaviz.Options{Format: schemaviz.FormatMermaid, IncludeColumns: true})

			c.Assert(err, qt.IsNil)
			c.Assert(string(output), qt.Equals, "erDiagram\n"+test.want)
		})
	}
}

// The names that need no change come last, so the ones before them have to step
// aside.
func TestRender_MermaidKeepsAnIdentifierForTheNameThatIsOne(t *testing.T) {
	c := qt.New(t)

	output, err := schemaviz.Render(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Dashed", Name: "a-b"}, {StructName: "Plain", Name: "a_b"}},
		Fields: []schemamodel.Field{
			{StructName: "Dashed", Name: "x-y", Type: "int"},
			{StructName: "Dashed", Name: "x y", Type: "int"},
			{StructName: "Dashed", Name: "x_y", Type: "int"},
			{StructName: "Plain", Name: "r", Type: "int", Foreign: "a-b(x_y)", ForeignKeyName: "fk"},
		},
	}, schemaviz.Options{Format: schemaviz.FormatMermaid, IncludeColumns: true})

	c.Assert(err, qt.IsNil)
	c.Assert(string(output), qt.Equals, `erDiagram
  a_b_2["a-b"] {
    int x_y_2 "x-y"
    int x_y_3 "x y"
    int x_y
  }
  a_b {
    int r FK
  }
  a_b_2 ||--o{ a_b : "fk"
`)
}

func TestRender_MermaidKeepsTheColumnsOfOneTableApart(t *testing.T) {
	c := qt.New(t)

	output, err := schemaviz.Render(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "A", Name: "a"}, {StructName: "B", Name: "b"}},
		Fields: []schemamodel.Field{
			{StructName: "A", Name: "имя", Type: "text"},
			{StructName: "A", Name: "дом", Type: "text", Primary: true},
			{StructName: "B", Name: "дом", Type: "text", Foreign: "a(дом)", ForeignKeyName: "b_дом_fkey"},
		},
	}, schemaviz.Options{Format: schemaviz.FormatMermaid, IncludeColumns: true})

	c.Assert(err, qt.IsNil)
	c.Assert(string(output), qt.Equals, `erDiagram
  a {
    text ___ "имя"
    text ____2 PK "дом"
  }
  b {
    text ___ FK "дом"
  }
  a ||--o{ b : "b#95;дом#95;fkey"
`)
}
