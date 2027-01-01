package root_test

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
)

var projectProbeFlags = map[string]string{
	"migrations checkpoint": "--shadow-db sqlite://dev.db --dry-run",
	"migrations down":       "--target 0 --dry-run",
	"migrations drift":      "--shadow-db sqlite://dev.db",
	"migrations generate":   "--schema-file schema.sql --name add_users",
	"migrations plan":       "--schema-file schema.sql",
	"migrations up":         "--dry-run",
	"migrations tag":        "tag1",
	"migrations rebase":     "--version 1",
	"migrations edit":       "--version 1",
	"migrations rm":         "--version 1",
	"migrations set":        "--version 1 --dry-run",
	"schema compare":        "--schema-file schema.sql",
	"schema apply":          "--schema-file schema.sql --dry-run",
	"schema diff":           "--from sqlite://target.db --to sqlite://new.db",
	"schema drift":          "--schema-file schema.sql",
	"schema lint":           "--schema-file schema.sql --dialect sqlite",
	"schema plan":           "--schema-file schema.sql --dry-run",
	"compat migrate apply":  "--dry-run",
	"compat migrate diff":   "next --dry-run",
	"compat migrate push":   "project",
	"compat schema apply":   "--dry-run",
	"compat schema clean":   "--dry-run",
	"compat schema diff":    "--from sqlite://target.db --to sqlite://new.db",
	"compat schema plan":    "--dry-run",
	"compat schema push":    "project",
	"migrations repair":     "--version 1",
	"schema validate":       "--dialect sqlite --schema-file schema.sql",
}

func runProjectSetting(c *qt.C, path, setting string) (int, string) {
	c.Helper()
	c.Chdir(c.TempDir())
	c.Setenv("EDITOR", "false")
	c.Setenv("PTAH_ATLAS_SECURITY_SCAN", "true")
	c.Setenv("PTAH_ATLAS_REGISTRY", "127.0.0.1:1/test")
	c.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "true")
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE sample (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("target.db", nil, 0o600), qt.IsNil)
	if strings.HasPrefix(path, "migrations ") {
		c.Assert(os.WriteFile("migrations/0000000001_users.up.sql", []byte("CREATE TABLE out_of_scope (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
		c.Assert(os.WriteFile("migrations/0000000001_users.down.sql", []byte("DROP TABLE out_of_scope;\n"), 0o600), qt.IsNil)
	}
	args := strings.Fields(strings.TrimPrefix(path, "compat "))
	args = append(args, strings.Fields(projectProbeFlags[path])...)
	env := "local"
	if setting == "env" {
		env = "absent_probe"
	}
	args = append(args, "--env", env)
	if strings.HasPrefix(path, "compat ") {
		content := "env \"local\" {\n url = \"sqlite://target.db\"\n src = \"file://schema.sql\"\n dev = \"sqlite://dev.db\"\n"
		if setting == "schemas" {
			// The lint adapter delegates to the native schema list parser.
			// It accepts quotes in identifiers but refuses embedded newlines.
			if path == "compat schema lint" {
				content += " schemas = [\"bad\\nscope\"]\n"
			} else {
				content += " schemas = [\"in\\\"valid\"]\n"
			}
		}
		content += " migration {\n dir = \"file://migrations\"\n"
		if strings.HasSuffix(setting, "timeout") {
			content += " " + strings.TrimPrefix(setting, "migration.") + " = \"bad_duration\"\n"
		}
		content += " }\n}\n"
		c.Assert(os.WriteFile("atlas.hcl", []byte(content), 0o600), qt.IsNil)
		cmd := atlas.NewCompatCommand("ptah-compat")
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetIn(strings.NewReader(""))
		code := root.RunContext(c.Context(), cmd, args...)
		return code, out.String()
	}
	content := "env:\n  local:\n    url: sqlite://target.db\n"
	if setting == "schemas" || setting == "schema" {
		content += "    schemas: [\"bad\\nscope\"]\n"
	}
	content += "    migration:\n      dir: migrations\n"
	if strings.HasSuffix(setting, "timeout") {
		content += "      " + strings.TrimPrefix(setting, "migration.") + ": bad_duration\n"
	}
	c.Assert(os.WriteFile("ptah.yaml", []byte(content), 0o600), qt.IsNil)
	stdout, stderr, code := runRoot(c, args...)
	return code, stderr + stdout
}

// A new project command or another setting on an existing command needs
// a working probe, including flags inherited from a compatibility namespace.
var projectSettingsByVerb = map[string]string{
	"db start":                    "env",
	"migrations checkpoint":       "env connect-timeout migration-lock-timeout schemas",
	"migrations down":             "env connect-timeout lock-timeout migration-lock-timeout statement-timeout",
	"migrations drift":            "env connect-timeout migration-lock-timeout",
	"migrations edit":             "env connect-timeout",
	"migrations generate":         "env connect-timeout schemas",
	"migrations lint":             "env",
	"migrations log":              "env connect-timeout",
	"migrations plan":             "env connect-timeout schemas",
	"migrations rebase":           "env connect-timeout",
	"migrations repair":           "env connect-timeout",
	"migrations rm":               "env connect-timeout",
	"migrations set":              "env connect-timeout",
	"migrations status":           "env connect-timeout",
	"migrations tag":              "env connect-timeout",
	"migrations test":             "env",
	"migrations up":               "env connect-timeout lock-timeout migration-lock-timeout statement-timeout",
	"migrations validate":         "env",
	"project adopt":               "env",
	"project inspect":             "env",
	"schema apply":                "env connect-timeout lock-timeout schemas",
	"schema compare":              "env connect-timeout schemas",
	"schema diff":                 "env connect-timeout schemas",
	"schema drift":                "env connect-timeout schemas",
	"schema inspect":              "env connect-timeout schemas",
	"schema lineage":              "env connect-timeout schemas",
	"schema lint":                 "env schemas",
	"schema plan":                 "env connect-timeout schemas",
	"schema render":               "env",
	"schema validate":             "env",
	"viz":                         "env",
	"compat migrate":              "env",
	"compat migrate apply":        "env lock-timeout",
	"compat migrate checkpoint":   "env lock-timeout schema",
	"compat migrate diff":         "env lock-timeout schema",
	"compat migrate down":         "env lock-timeout",
	"compat migrate drift":        "env lock-timeout",
	"compat migrate edit":         "env",
	"compat migrate hash":         "env",
	"compat migrate import":       "env",
	"compat migrate lint":         "env",
	"compat migrate ls":           "env",
	"compat migrate new":          "env",
	"compat migrate push":         "env lock-timeout",
	"compat migrate rebase":       "env",
	"compat migrate rm":           "env",
	"compat migrate set":          "env",
	"compat migrate show":         "env",
	"compat migrate status":       "env",
	"compat migrate test":         "env",
	"compat migrate validate":     "env",
	"compat schema":               "env",
	"compat schema apply":         "env lock-timeout schema",
	"compat schema clean":         "env",
	"compat schema diff":          "env schema",
	"compat schema fmt":           "env",
	"compat schema inspect":       "env schema",
	"compat schema lint":          "env schema",
	"compat schema plan":          "env lock-timeout schema",
	"compat schema plan approve":  "env",
	"compat schema plan lint":     "env lock-timeout schema",
	"compat schema plan list":     "env",
	"compat schema plan new":      "env lock-timeout schema",
	"compat schema plan pull":     "env",
	"compat schema plan push":     "env",
	"compat schema plan rm":       "env",
	"compat schema plan test":     "env",
	"compat schema plan validate": "env lock-timeout schema",
	"compat schema push":          "env lock-timeout schema",
	"compat schema stats inspect": "env connect-timeout schema schemas",
	"compat schema test":          "env schema",
	"compat schema validate":      "env",
	"compat script exec":          "env",
	"compat script loop":          "env",
	"compat script push":          "env",
	"compat script query":         "env",
	"compat script test":          "env",
	"compat security":             "env",
	"compat security scan":        "env",
	"compat tool docker":          "env",
}

// Each flag has one project value. Both schema spellings select the same
// field. The operation-specific exceptions below distinguish unrelated locks.
var projectSettingKeys = map[string]string{
	"env":                    "env",
	"schemas":                "schemas",
	"schema":                 "schemas",
	"connect-timeout":        "migration.connect_timeout",
	"lock-timeout":           "migration.lock_timeout",
	"migration-lock-timeout": "migration.migration_lock_timeout",
	"statement-timeout":      "migration.statement_timeout",
}

var settingExceptions = map[string]string{
	"schema lineage/connect-timeout":              "The live input requires --db-url, which excludes --env. The project selects an offline source.",
	"schema lineage/schemas":                      "The schema selector is live-only and cannot accompany a project source.",
	"schema apply/lock-timeout":                   "The apply lock bounds the whole run. The project value limits each versioned migration.",
	"compat migrate/env":                          "This namespace prints help.",
	"compat schema/env":                           "This namespace prints help.",
	"compat security/env":                         "This namespace prints help.",
	"compat migrate import/env":                   "The converter takes source and destination directories directly.",
	"compat schema fmt/env":                       "The formatter edits files and does not evaluate them.",
	"compat schema plan approve/env":              "The command refuses remote approval.",
	"compat schema plan list/env":                 "The command refuses remote plan listing.",
	"compat schema plan push/env":                 "The command refuses remote plan publication.",
	"compat schema plan pull/env":                 "The command refuses remote plan download.",
	"compat schema plan rm/env":                   "The command refuses remote plan removal.",
	"compat migrate push/lock-timeout":            "This is a dev database lock for validation before upload.",
	"compat schema apply/lock-timeout":            "This is the schema apply lock.",
	"compat schema push/lock-timeout":             "This is a dev database lock for schema loading.",
	"compat schema plan/lock-timeout":             "Schema plans refuse an explicit lock timeout and do not run migrations.",
	"compat schema plan lint/lock-timeout":        "Lint on a saved plan does not run migrations.",
	"compat schema plan new/lock-timeout":         "Planning does not take a migration lock.",
	"compat schema plan validate/lock-timeout":    "Plan validation does not take a migration lock.",
	"compat schema stats inspect/connect-timeout": "The Atlas project grammar has no migration.connect_timeout. Only ptah.yaml defines it.",
}

func projectSettingInventory() map[string]string {
	found := make(map[string]string)
	for _, tree := range []*cobra.Command{root.NewRootCommand(), atlas.NewCompatCommand("ptah-compat")} {
		walkCommands(tree, func(cmd *cobra.Command) {
			if cmd.Flag("env") == nil || !cmd.Runnable() || cmd.CommandPath() == "ptah seed" {
				return
			}
			path := strings.TrimPrefix(strings.TrimPrefix(cmd.CommandPath(), "ptah "), "ptah-")
			flags := []string{"env"}
			var settings []string
			for flag := range projectSettingKeys {
				if flag != "env" && cmd.Flag(flag) != nil {
					settings = append(settings, flag)
				}
			}
			slices.Sort(settings)
			found[path] = strings.Join(append(flags, settings...), " ")
		})
	}
	return found
}

func TestProjectSettingsReachEachVerb(t *testing.T) {
	c := qt.New(t)
	c.Check(projectSettingInventory(), qt.DeepEquals, projectSettingsByVerb)
	for path, flags := range projectSettingsByVerb {
		for flag := range strings.FieldsSeq(flags) {
			checkProjectSetting(t, path, flag)
		}
	}
	// The clean command has no schema flag. Its project can still restrict
	// which objects it may remove.
	checkProjectSetting(t, "compat schema clean", "schema")
}

func checkProjectSetting(t *testing.T, path, flag string) {
	t.Helper()
	name := path + "/" + flag
	if reason := settingExceptions[name]; reason != "" {
		return
	}
	t.Run(name, func(t *testing.T) {
		c := qt.New(t)
		key := projectSettingKeys[flag]
		code, out := runProjectSetting(c, path, key)
		c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, projectSettingDiagnostic(path, key))
	})
}

func projectSettingDiagnostic(path, key string) string {
	switch key {
	case "env":
		return "absent_probe"
	case "schemas":
		if strings.HasPrefix(path, "compat ") && path != "compat schema lint" {
			return "--schema"
		}
		return "a schema list is one line"
	case "migration.migration_lock_timeout":
		// These commands reject an advisory lock on SQLite before parsing its duration.
		if path == "migrations up" || path == "migrations down" {
			return key
		}
	}
	return "bad_duration"
}
