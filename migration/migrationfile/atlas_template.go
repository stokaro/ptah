package migrationfile

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"strings"
	"text/template"
	"text/template/parse"
)

// A dot action cannot start with an ellipsis: prompts can contain literal {{ ... }}.
var atlasTemplateActionRe = regexp.MustCompile(`{{-?\s*((?:define|template|if|else|end|range|with|block)\b|\$|\.(?:[^.]|$))`)

// AtlasTemplateData is the default data object used for Atlas SQL templates.
type AtlasTemplateData struct {
	Env string
}

// LooksAtlasTemplateSQL reports whether sql contains Go template actions.
func LooksAtlasTemplateSQL(sql string) bool {
	return atlasTemplateActionRe.MatchString(sql)
}

// RenderAtlasTemplateSQL renders an Atlas SQL template migration file.
//
// Every file is read through [SQLText], the root file and each shared
// template alike, so a byte order mark at the start of a file reaches neither
// the template engine nor the returned SQL.
//
// Shared templates may live anywhere in fsys, subdirectories included. One is
// referenced by its path with the .sql extension stripped, so
// {{ template "shared/users" . }} names shared/users.sql. A root file that
// uses no template action at all is returned unchanged with rendered=false.
// Literal placeholders such as {{DATE}} and {{ ... }} do not select template
// rendering. Dot actions such as {{ .Env }} still render inside SQL strings.
//
// A nil data argument renders with a zero [AtlasTemplateData]. A key that
// map-typed data does not carry renders as the map's zero element value rather
// than failing the render; a field the data's struct type does not declare —
// [AtlasTemplateData] included — still fails the render.
func RenderAtlasTemplateSQL(fsys fs.FS, filename string, data any) (sql string, rendered bool, err error) {
	raw, err := fs.ReadFile(fsys, filename)
	if err != nil {
		return "", false, fmt.Errorf("failed to read migration file: %w", err)
	}
	text := SQLText(string(raw))
	if !LooksAtlasTemplateSQL(text) {
		return text, false, nil
	}

	renderedSQL, err := renderAtlasTemplateSQL(fsys, filename, text, data)
	if err != nil {
		return "", false, err
	}
	return renderedSQL, true, nil
}

func renderAtlasTemplateSQL(fsys fs.FS, filename, source string, data any) (string, error) {
	rootName := path.Clean(filename)
	tmpl, err := template.New(rootName).Option("missingkey=zero").Parse(source)
	if err != nil {
		return "", fmt.Errorf("failed to parse SQL template %s: %w", filename, err)
	}
	shared := make(map[string][]*template.Template)
	err = fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || p == rootName || !strings.EqualFold(path.Ext(p), ".sql") {
			return nil
		}
		raw, err := fs.ReadFile(fsys, p)
		if err != nil {
			return fmt.Errorf("failed to read SQL template %s: %w", p, err)
		}
		text := SQLText(string(raw))
		if !LooksAtlasTemplateSQL(text) {
			return nil
		}
		peer, err := template.New(atlasTemplateReferenceName(p)).Parse(text)
		if err != nil {
			return fmt.Errorf("failed to parse SQL template %s: %w", p, err)
		}
		for _, def := range peer.Templates() {
			def.Tree.ParseName = p
			shared[def.Name()] = append(shared[def.Name()], def)
		}
		return nil
	})
	if err != nil {
		return "", err
	}

	if err := bindSharedTemplates(tmpl, shared); err != nil {
		return "", err
	}
	var out bytes.Buffer
	if err := tmpl.ExecuteTemplate(&out, rootName, atlasTemplateData(data)); err != nil {
		return "", fmt.Errorf("failed to render SQL template %s: %w", filename, err)
	}
	return out.String(), nil
}

func atlasTemplateReferenceName(filename string) string {
	return strings.TrimSuffix(filename, path.Ext(filename))
}

func atlasTemplateData(data any) any {
	if data != nil {
		return data
	}
	return AtlasTemplateData{}
}

// Only references reachable from the selected migration need a unique owner.
// An unrelated migration may define its own block with the same name.
func bindSharedTemplates(root *template.Template, shared map[string][]*template.Template) error {
	seen := map[string]bool{root.Name(): true}
	pending := []*parse.ListNode{root.Tree.Root}
	for len(pending) > 0 {
		list := pending[0]
		pending = pending[1:]
		if list == nil {
			continue
		}
		for _, node := range list.Nodes {
			switch n := node.(type) {
			case *parse.TemplateNode:
				if seen[n.Name] {
					continue
				}
				seen[n.Name] = true
				def, err := resolveTemplate(root, n.Name, shared[n.Name])
				if err != nil {
					return err
				}
				if def != nil {
					pending = append(pending, def.Tree.Root)
				}
			case *parse.IfNode:
				pending = append(pending, n.List, n.ElseList)
			case *parse.RangeNode:
				pending = append(pending, n.List, n.ElseList)
			case *parse.WithNode:
				pending = append(pending, n.List, n.ElseList)
			}
		}
	}
	return nil
}

func resolveTemplate(root *template.Template, name string, shared []*template.Template) (*template.Template, error) {
	if local := root.Lookup(name); local != nil {
		return local, nil
	}
	switch len(shared) {
	case 0:
		return nil, nil // ExecuteTemplate reports missing references only when executed.
	case 1:
		return root.AddParseTree(name, shared[0].Tree)
	default:
		return nil, fmt.Errorf("SQL template %s: %q is defined by both %s and %s", root.Name(), name, shared[0].Tree.ParseName, shared[1].Tree.ParseName)
	}
}
