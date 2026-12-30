package cmdrefviews_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/cmdrefviews"
	"ptah.run/internal/envbinding"
)

// repeatableReadings is how every bound pflag stringArray of tree reads its
// variable, by flag name. A flag declared whole with [envbinding.ReadWhole] is
// keyed by its command and name.
func repeatableReadings(tree *cobra.Command, found map[string]string) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
			if _, bound := envbinding.Of("PTAH", flag); !bound || flag.Value.Type() != "stringArray" {
				return
			}
			key, reading := flag.Name, "one value"
			if envbinding.List(flag) {
				reading = "list"
			}
			if !envbinding.List(flag) && envbinding.ListName(flag.Name) {
				key = cmd.CommandPath() + " --" + flag.Name
			}
			found[key] = reading
		})
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(tree)
}

// TestEveryRepeatableVariableIsClassified holds each repeatable flag that reads
// a variable to a decision: the variable is a list, so `a,b` is two values, or
// it is one value, because a value of the flag can hold a comma. A list read as
// one value switches off a protection flag without a word (stokaro/ptah#8405),
// and a path split at its comma names another file. A new flag name fails here
// until it is placed.
func TestEveryRepeatableVariableIsClassified(t *testing.T) {
	c := qt.New(t)
	found := make(map[string]string)

	repeatableReadings(root.NewRootCommand(), found)
	repeatableReadings(cmdrefviews.Compat(atlascompatpolicy.Full()), found)

	c.Assert(found, qt.DeepEquals, map[string]string{
		"accept-finding":             "one value",
		"atlas-project-var":          "one value",
		"backup":                     "one value",
		"data-table":                 "list",
		"db-url":                     "one value",
		"dialect":                    "list",
		"directive":                  "one value",
		"disable":                    "list",
		"drift-exclude":              "list",
		"exclude":                    "list",
		"file":                       "one value",
		"from":                       "one value",
		"ignore":                     "list",
		"ignore-extension":           "list",
		"include":                    "list",
		"protected-env":              "list",
		"protected-table":            "list",
		"ptah schema drift --ignore": "one value",
		"root-dir":                   "one value",
		"schema":                     "list",
		"schema-file":                "one value",
		"tag":                        "list",
		"to":                         "one value",
		"url":                        "one value",
		"var":                        "one value",
		"version":                    "list",
	})
}
