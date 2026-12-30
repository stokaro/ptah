package atlasreport

import (
	"encoding/json"
	"io"

	"ptah.run/internal/schemaclean"
)

type SchemaCleanOptions struct {
	Driver  string
	URL     string
	DryRun  bool
	Applied bool
	Plan    schemaclean.Plan
}

type SchemaClean struct {
	Env     atlasEnv            `json:"Env"`
	DryRun  bool                `json:"DryRun"`
	Applied bool                `json:"Applied"`
	Objects []SchemaCleanObject `json:"Objects,omitempty"`
	Changes []SchemaCleanChange `json:"Changes,omitempty"`
}

type SchemaCleanObject struct {
	Type       string `json:"Type"`
	Schema     string `json:"Schema,omitempty"`
	Table      string `json:"Table,omitempty"`
	Name       string `json:"Name"`
	Parameters string `json:"Parameters,omitempty"`
}

type SchemaCleanChange struct {
	Type       string `json:"Type"`
	Schema     string `json:"Schema,omitempty"`
	Table      string `json:"Table,omitempty"`
	Name       string `json:"Name"`
	Parameters string `json:"Parameters,omitempty"`
	Cmd        string `json:"Cmd"`
}

func NewSchemaClean(opts SchemaCleanOptions) SchemaClean {
	return SchemaClean{
		Env: atlasEnv{
			Driver: opts.Driver,
			URL:    atlasRedactedURL(opts.URL),
		},
		DryRun:  opts.DryRun,
		Applied: opts.Applied,
		Objects: schemaCleanObjects(opts.Plan.Objects),
		Changes: schemaCleanChanges(opts.Plan.Changes),
	}
}

func WriteSchemaClean(w io.Writer, format string, result SchemaClean) error {
	return renderAtlasGoTemplate(w, ptahTemplateWording("atlas-schema-clean-format"), format, result, templateHelpers{})
}

func ValidateSchemaCleanTemplate(format string) error {
	return renderAtlasGoTemplate(io.Discard, ptahTemplateWording("atlas-schema-clean-format"), format, sampleSchemaClean(), templateHelpers{})
}

func sampleSchemaClean() SchemaClean {
	return NewSchemaClean(SchemaCleanOptions{
		Driver:  "sqlite",
		URL:     "sqlite://sample.db?password=hidden",
		DryRun:  true,
		Applied: false,
		Plan: schemaclean.Plan{
			Objects: []schemaclean.Object{
				{Type: schemaclean.ObjectTypeTable, Name: "users"},
			},
			Changes: []schemaclean.Change{
				{Type: schemaclean.ObjectTypeTable, Name: "users", Cmd: `DROP TABLE IF EXISTS "users"`},
			},
		},
	})
}

func schemaCleanObjects(input []schemaclean.Object) []SchemaCleanObject {
	objects := make([]SchemaCleanObject, 0, len(input))
	for _, object := range input {
		objects = append(objects, SchemaCleanObject{
			Type:       object.Type,
			Schema:     object.Schema,
			Table:      object.Table,
			Name:       object.Name,
			Parameters: object.Parameters,
		})
	}
	return objects
}

func schemaCleanChanges(input []schemaclean.Change) []SchemaCleanChange {
	changes := make([]SchemaCleanChange, 0, len(input))
	for _, change := range input {
		changes = append(changes, SchemaCleanChange{
			Type:       change.Type,
			Schema:     change.Schema,
			Table:      change.Table,
			Name:       change.Name,
			Parameters: change.Parameters,
			Cmd:        change.Cmd,
		})
	}
	return changes
}

// MarshalJSON exposes an applied file to atlasexec. Templates can still
// branch on .Applied before serialization. A dry run has no applied file.
func (s SchemaClean) MarshalJSON() ([]byte, error) {
	type fields SchemaClean
	type appliedFile struct{ Applied []string }
	var applied *appliedFile
	if s.Applied {
		applied = &appliedFile{Applied: make([]string, len(s.Changes))}
		for i, change := range s.Changes {
			applied.Applied[i] = change.Cmd
		}
	}
	return json.Marshal(struct {
		fields
		atlasEnv
		Applied *appliedFile `json:"Applied,omitempty"`
	}{fields(s), s.Env, applied})
}
