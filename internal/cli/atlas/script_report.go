package atlas

import (
	"encoding/json"
	"fmt"
	"io"
	"text/template"
	"time"

	"ptah.run/internal/atlasscript"
)

type scriptEntry struct {
	atlasscript.Trace
	Name       string
	Kind       atlasscript.Kind
	Start, End time.Time
	Error      string
}

type scriptReport struct {
	template *template.Template
	entry    scriptEntry
}

func newScriptReport(format string, script atlasscript.Script) (*scriptReport, error) {
	if format == "" {
		return nil, nil
	}
	funcs := template.FuncMap{"json": func(v any) (string, error) { b, err := json.Marshal(v); return string(b), err }}
	tmpl, err := template.New("script").Option("missingkey=error").Funcs(funcs).Parse(format)
	if err != nil {
		return nil, fmt.Errorf("parse --format: %w", err)
	}
	return &scriptReport{template: tmpl, entry: scriptEntry{Name: script.Name, Kind: script.Kind, Start: time.Now()}}, nil
}

func (r *scriptReport) write(w io.Writer, runErr error) error {
	r.entry.End = time.Now()
	if runErr != nil {
		r.entry.Error = runErr.Error()
	}
	report := struct {
		Scripts    []scriptEntry
		Start, End time.Time
		Error      string
	}{[]scriptEntry{r.entry}, r.entry.Start, r.entry.End, r.entry.Error}
	if err := r.template.Execute(w, report); err != nil {
		return fmt.Errorf("render --format: %w", err)
	}
	return nil
}
