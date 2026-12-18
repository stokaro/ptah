package atlashclrender_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashclrender"
)

// noteEncoder writes each gadget as a `note` block whose one attribute,
// `text`, holds the encoder's text.
type noteEncoder struct {
	text string
}

func (e noteEncoder) EncodeHCL(_ context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	blocks := make([]hclext.EncodedBlock, 0, len(request.Objects))
	for _, object := range request.Objects {
		blocks = append(blocks, hclext.EncodedBlock{Type: "note", Placement: hclext.AfterTables, Name: object.Ref.Name.Source, Object: object.Ref,
			Attributes: []hclext.EncodedAttribute{{Name: "text", Value: hclext.Value{Kind: hclext.String, Text: e.text}}}})
	}
	return hclext.EncodeResult{Blocks: blocks}, nil
}

// renderedNote is the `note` block Render writes for text.
func renderedNote(c *qt.C, text string) string {
	c.Helper()
	result, err := atlashclrender.Render(gadgetDocument(gadgetObject("", "n", "widget")),
		atlashclrender.Options{HCL: gadgetOwners(noteEncoder{text: text})})
	c.Assert(err, qt.IsNil)
	_, block, found := strings.Cut(string(result.Data), "note \"n\" {\n")
	c.Assert(found, qt.IsTrue, qt.Commentf("%s", result.Data))
	return block
}

// Text that spans lines and ends with a newline, such as the indented JSON a
// provider writes for a document, is written as a flush heredoc one level
// deeper than its attribute. A template sequence is escaped, and a line that
// would close the heredoc moves the delimiter on.
func TestRender_WritesMultilineOwnerTextAsHeredoc(t *testing.T) {
	for _, test := range []struct {
		name, text, want string
	}{
		{
			name: "an indented document",
			text: "{\n  \"$jsonSchema\": {\n    \"required\": [\n      \"email\"\n    ]\n  }\n}\n",
			want: "  text = <<-EOT\n    {\n      \"$jsonSchema\": {\n        \"required\": [\n          \"email\"\n        ]\n      }\n    }\n  EOT\n}\n\n",
		},
		{
			name: "template sequences",
			text: "${name}\n%{ if x }\n",
			want: "  text = <<-EOT\n    $${name}\n    %%{ if x }\n  EOT\n}\n\n",
		},
		{
			name: "a line that spells the delimiter",
			text: "a\nEOT\n",
			want: "  text = <<-EOT1\n    a\n    EOT\n  EOT1\n}\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(renderedNote(c, test.text), qt.Equals, test.want)
		})
	}
}

// Text a heredoc would not read back unchanged stays a quoted string: one
// line, a last line without a newline, and lines that all start with spaces,
// which a flush heredoc would remove.
func TestRender_QuotesOwnerTextAHeredocWouldChange(t *testing.T) {
	for _, test := range []struct {
		name, text, want string
	}{
		{name: "one line", text: "one line\n", want: "  text = \"one line\\n\"\n}\n\n"},
		{name: "no final newline", text: "a\nb", want: "  text = \"a\\nb\"\n}\n\n"},
		{name: "every line indented", text: "  a\n  b\n", want: "  text = \"  a\\n  b\\n\"\n}\n\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(renderedNote(c, test.text), qt.Equals, test.want)
		})
	}
}
