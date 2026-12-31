# PostgreSQL Extension Ignore Functionality

This document describes the PostgreSQL extension ignore functionality in Ptah, which allows you to configure which extensions should be ignored during schema migrations.

## Overview

Some PostgreSQL extensions (like `plpgsql`) are installed by default in databases and should not be managed by migration systems. The ignore functionality provides:

- **Configurable ignore list**: Specify which extensions to ignore
- **Default behavior**: `plpgsql` is ignored by default
- **Programmatic API**: Clean Go API for library usage
- **Three ways to set the list**: keep the defaults, replace them, or add to them
- **Reachable from the CLI**: `--ignore-extension` and the `ignore_extensions`
  key in `ptah.yaml`

## CLI Usage

The commands that compare a desired schema with another state take a
repeatable `--ignore-extension`: `ptah schema apply`, `ptah schema plan`,
`ptah schema diff`, `ptah schema compare`, `ptah schema drift`,
`ptah migrations plan` and `ptah migrations generate`.

```bash
ptah migrations plan --root-dir ./models --db-url "$DATABASE_URL" \
  --ignore-extension pg_trgm
```

`ptah schema apply --plan` refuses the flag: the saved plan is executed as
written, so give the list to `ptah schema plan` when you save it.

The list can live in `ptah.yaml` instead, which is where it belongs when every
invocation would repeat it:

```yaml
ignore_extensions:
  - pg_trgm
```

The default protections, including `plpgsql`, always apply to these commands.
`--ignore-extension` and its `PTAH_IGNORE_EXTENSION` binding add names to the
project list. The variable holds a list separated
by commas, such as `PTAH_IGNORE_EXTENSION=pg_trgm,citext`. `ptah schema apply`
and `ptah migrations generate` refuse it when it is empty, since an empty value
read as unset could drop an extension.

Every native command that compares a schema with a database and reads
`ptah.yaml` reads the key. Besides the commands above, these are
`ptah migrations drift`, the drift check of `ptah migrations up --check-drift`,
`ptah migrations down --plan` and `ptah schema serve`. They take no flag, so
the key is how they are told. `ptah schema serve` reads the top-level key of
`./ptah.yaml`.

This is what an extension a bootstrap step creates needs: declaring it instead
hands Ptah the object, and that includes removing it.

## Key Behaviors

When an extension is ignored:
- 🚫 **Never created** either, even when the target schema declares it
- ❌ **Never deleted** even if missing from target schema  
- 🚫 **Excluded from diff calculations** (treated as if it doesn't exist)
- 🔍 **Filtered out** before schema comparison

## Library Usage

### Basic Usage (Default Behavior)

```go
package main

import (
    "context"
    "fmt"
    "time"

    "ptah.run/core/goschema"
    "ptah.run/dbschema"
    "ptah.run/engine/builtin"
    "ptah.run/feature/pgextension"
    "ptah.run/migration/schemadiff"
)

func main() {
    // Parse your Go entities
    runtime, err := builtin.New()
    if err != nil {
        panic(err)
    }
    generated, err := goschema.ParseDir(runtime.Annotations(), "./models")
    if err != nil {
        panic(err)
    }

    // Connect to database and read current schema. Supply a context so the
    // initial Ping cannot block indefinitely on a stuck host.
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    conn, err := dbschema.ConnectToDatabase(ctx, "postgres://user:pass@localhost/db")
    if err != nil {
        panic(err)
    }
    defer dbschema.CloseAndWarn(conn)

    database, err := conn.Reader().ReadSchemaContext(ctx)
    if err != nil {
        panic(err)
    }

    // Compare with the connected target and default options (ignores "plpgsql").
    diff, err := schemadiff.CompareWithDatabase(ctx, conn, generated, database, nil, runtime)
    if err != nil {
        panic(err)
    }
    
    // The extension owner's changes are in diff.FeatureChanges. plpgsql in
    // the database is not among them: the default list ignores it.
    for _, record := range diff.FeatureChanges {
        if change, ok := record.Value.(*pgextension.Change); ok {
            fmt.Printf("%s: installed %v, declared %v\n", pgextension.Name(record.Subject), change.Before, change.After)
        }
    }
}
```

### Custom Ignore List

The following fragments reuse the context, runtime, and schema snapshots from
the preceding example.

```go
import "ptah.run/config"

// Ignore specific extensions only
opts := config.WithIgnoredExtensions("plpgsql", "adminpack", "pg_stat_statements")
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
```

### Add to Default Ignore List

```go
// Keep default (plpgsql) and add more
opts := config.WithAdditionalIgnoredExtensions("adminpack", "pg_stat_statements")
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
// Result: ignores ["plpgsql", "adminpack", "pg_stat_statements"]
```

### Manage all extensions

Leaving `IgnoredExtensions` nil in a `config.CompareOptions` literal keeps
the default exclusion of `plpgsql`. Set the field to a non-nil empty slice
or call `config.WithIgnoredExtensions()` to manage every extension.

```go
// Don't ignore any extensions (manage everything)
opts := config.WithIgnoredExtensions() // Empty list
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
// Result: even plpgsql will be managed
```

## Configuration API

### CompareOptions

`IgnoredExtensions` is the field this page is about. The
[package documentation](https://pkg.go.dev/ptah.run/config#CompareOptions) lists
the other fields. Set `Dialect` as well: it selects the target engine whose rules
the comparison applies.

```go
type CompareOptions struct {
    // ...
    IgnoredExtensions []string
    // ...
    Dialect string
    // ...
}
```

### Factory Functions

```go
// Default options (ignores "plpgsql")
opts := config.DefaultCompareOptions()

// Custom ignore list (replaces defaults)
opts := config.WithIgnoredExtensions("plpgsql", "adminpack")

// Add to defaults (keeps "plpgsql" + adds more)
opts := config.WithAdditionalIgnoredExtensions("adminpack")
```

### Utility Methods

```go
// Check if an extension is ignored
if opts.IsExtensionIgnored("plpgsql") {
    // Extension will be ignored
}

// Keep only the extensions the comparison will see
var kept []string
for _, name := range []string{"plpgsql", "pg_trgm", "adminpack"} {
    if !opts.IsExtensionIgnored(name) {
        kept = append(kept, name)
    }
}
```

## Real-World Examples

### Development Environment

```go
// Development: ignore common pre-installed extensions
opts := config.WithIgnoredExtensions("plpgsql", "adminpack")
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
```

### Production Environment

```go
// Production: be more conservative, ignore more extensions
opts := config.WithAdditionalIgnoredExtensions(
    "adminpack",
    "pg_stat_statements", 
    "pg_buffercache",
)
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
```

### Testing Environment

```go
// Testing: manage all extensions for complete control
opts := config.WithIgnoredExtensions() // Empty - manage everything
opts.Dialect = "postgres"
diff, err := schemadiff.CompareWithOptions(ctx, generated, database, opts, runtime)
if err != nil {
    panic(err)
}
```

## Migration Generation

The ignore functionality automatically integrates with migration generation:

```go
import (
    "context"
    "time"

    "ptah.run/migration/generator"
)

// Generate migration with custom extension ignore options
opts := generator.GenerateMigrationOptions{
    Runtime:       runtime,
    CompareOptions: config.WithAdditionalIgnoredExtensions("adminpack"),
    GoEntitiesDir: "./models",
    DatabaseURL:   "postgres://user:pass@localhost/db",
    MigrationName: "update_schema",
    OutputDir:     "./migrations",
}

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

files, err := generator.GenerateMigration(ctx, opts)
```

## Common Extensions to Ignore

- **`plpgsql`**: PostgreSQL procedural language (usually pre-installed)
- **`adminpack`**: Administrative functions (often pre-installed)
- **`pg_stat_statements`**: Query statistics (monitoring extension)
- **`pg_buffercache`**: Buffer cache inspection (monitoring extension)

## Best Practices

1. **Start with defaults**: Use `CompareWithDatabase` with the selected runtime and nil options for a live target
2. **Be explicit in production**: Use `CompareWithOptions()` with explicit ignore lists
3. **Document your choices**: Comment why specific extensions are ignored
4. **Test thoroughly**: Verify ignore behavior in your test environment
5. **Review regularly**: Periodically review your ignore list as your system evolves

## Comparison Errors

Every comparison requires a context and a selected runtime. Handle its error
before using the diff. Non-reporting entry points return no diff when available
coverage cannot establish the requested state. Use a reporting entry point when
your application can present both established changes and structured limits.
