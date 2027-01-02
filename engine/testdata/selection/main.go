// This program is copied into an independent module by the external-provider
// test. It assembles a runtime from a bundled owner and one of its own through
// public contracts alone, and plans what Go annotations declare for it.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"ptah.run/core/goschema"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
)

const source = `package models

//ptah:schema:extension name="pg_trgm"
//ptah:schema:table name="documents"
type Document struct {
	//ptah:schema:field name="body" type="TEXT"
	Body string
}
`

func run(ctx context.Context) error {
	runtime, err := builtin.Select([]string{pgextension.Owner}, engine.Provider{ID: "example.org/notes"})
	if err != nil {
		return err
	}
	schema, err := goschema.ParseSource(runtime.Annotations(), "models.go", source)
	if err != nil {
		return err
	}
	if schema.FeatureObjects.Len() != 1 {
		return errors.New("the extension directive declared nothing")
	}
	if _, err := runtime.Codecs().EncodeObjects(ctx, schemaext.Desired, schema.FeatureObjects); err != nil {
		return err
	}
	rendered, err := runtime.RenderSchema(ctx, renderer.SchemaRequest{Target: "postgres", Schema: &schema})
	if err != nil {
		return err
	}
	for _, statement := range rendered.Statements {
		fmt.Print(statement)
	}
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
