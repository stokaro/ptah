package atlas

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/internal/atlasreport"
	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/migration/migrator"
	"ptah.run/migration/safety"
)

// driftTemplateData follows atlasexec.MigrateDrift. A reader can distinguish
// a clean target from a comparison failure even when both have no changes.
type driftTemplateData struct {
	URL, Dir, Mode, Version string
	Pending                 int
	Drifted                 bool
	Fingerprint             string
	Summary                 *driftSummary
	Changes                 []driftChange
	Cached                  bool
	Error                   string
}
type driftChange struct {
	Type, Kind, Object string
	Cmds               []string
}
type driftSummary struct {
	Total, Extra, Missing, Modified int
	Types                           map[string]int
}

func prepareDriftTemplate(format string) (migrationsdrift.RenderTarget, error) {
	if format == "" {
		return nil, nil
	}
	tmpl, err := atlasreport.ParseDriftTemplate(format)
	if err != nil {
		return nil, err
	}
	return func(out io.Writer, url, dir string, doc migrationsdrift.Document, failure string) error {
		data, err := driftData(url, dir, doc, failure)
		if err != nil {
			return err
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return err
		}
		if !bytes.HasSuffix(buf.Bytes(), []byte("\n")) {
			buf.WriteByte('\n')
		}
		_, err = buf.WriteTo(out)
		return err
	}, nil
}

func driftData(url, dir string, doc migrationsdrift.Document, failure string) (driftTemplateData, error) {
	data := driftTemplateData{URL: url, Dir: dir, Mode: "local", Version: doc.CurrentVersion, Pending: len(doc.Pending), Error: failure}
	if failure != "" {
		return data, nil
	}
	data.Drifted = doc.Check.Outcome == migrator.DriftDrifted
	data.Summary = &driftSummary{Types: map[string]int{}}
	if !data.Drifted {
		return data, nil
	}
	cmds := driftCommands(doc)
	for _, finding := range doc.Check.Findings {
		change := driftObject(finding)
		data.Summary.Types[change.Type]++
		data.Summary.Total++
		switch change.Kind {
		case "extra":
			data.Summary.Extra++
		case "missing":
			data.Summary.Missing++
		default:
			data.Summary.Modified++
		}
		change.Cmds = cmds[change.Object]
		if len(doc.Check.Findings) == 1 {
			change.Cmds = doc.Statements
		}
		data.Changes = append(data.Changes, change)
	}
	key, err := driftFingerprint(doc)
	data.Fingerprint = key
	return data, err
}

func driftObject(finding migrator.DriftFinding) driftChange {
	object := finding.Object
	if object == "" {
		object = finding.Table
	}
	kind, typ, ok := strings.Cut(finding.Kind, "_")
	if !ok || kind != "missing" && kind != "extra" {
		kind = "modified"
		typ = strings.TrimSuffix(finding.Kind, "_mismatch")
	}
	return driftChange{Type: typ, Kind: kind, Object: object}
}

// Associate SQL by its parsed target. A table rebuild can serve more than one
// column. Never assign a statement to an object just by its position in the plan.
func driftCommands(doc migrationsdrift.Document) map[string][]string {
	commands := map[string][]string{}
	for _, sql := range doc.Statements {
		for _, target := range safety.StatementTargets(sql, doc.Dialect) {
			for _, parts := range target.Objects {
				name := strings.Join(parts, ".")
				for _, finding := range doc.Check.Findings {
					obj := driftObject(finding).Object
					child := strings.TrimPrefix(obj, finding.Table+".")
					direct := name == obj || finding.Table != "" && name == child && finding.Column == "" && finding.Constraint == ""
					if !direct && name != finding.Table {
						continue
					}
					if !direct && target.Clause != "" && !clauseNames(target.Clause, child) {
						continue
					}
					commands[obj] = append(commands[obj], sql)
				}
			}
		}
	}
	return commands
}

func clauseNames(clause, child string) bool {
	for _, part := range strings.Split(clause, ", ") {
		for _, word := range strings.Fields(part) {
			if strings.EqualFold(strings.Trim(word, "`\"[]"), child) {
				return true
			}
		}
	}
	return false
}

// A drift key excludes connection details and the order in which the catalog
// returned objects. Include reconciliation SQL so a change of value on the
// same object produces a different key.
func driftFingerprint(doc migrationsdrift.Document) (string, error) {
	var entries []string
	for _, finding := range doc.Check.Findings {
		encoded, err := json.Marshal(finding)
		if err != nil {
			return "", err
		}
		entries = append(entries, "finding "+string(encoded))
	}
	for _, sql := range doc.Statements {
		entries = append(entries, "sql "+sql)
	}
	slices.Sort(entries)
	encoded, err := json.Marshal(entries)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), nil
}
