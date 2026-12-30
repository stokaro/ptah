# Dynamic Integration Testing with Versioned Entities

Dynamic scenarios test migrations by loading Go entities, computing
schema changes, applying the migrations and inspecting the resulting database.

## Versioned entities

The [fixture directories](internal/fixtures/entities/) hold the schema
versions. A version name starts with a three-digit number and a hyphen.
Use the full directory name in code. The prefixes `016` and `017` each
occur twice, so the prefix alone cannot identify a fixture.

## Dynamic test scenarios

Run `ptah-integration-test list --dynamic` for the registered scenarios
and their descriptions. Each scenario chooses its own path through the
fixtures in [scenarios_dynamic.go](../internal/integrationharness/scenarios_dynamic.go).

- `dynamic_basic_evolution` applies every version from `000` through `013`.
- `dynamic_skip_versions` applies `000` → `005` → `012`. This checks that a
  direct migration reaches the intended schema without the intervening versions.

## VersionedEntityManager API

```go
// Create manager with fixtures filesystem
vem, err := NewVersionedEntityManager(fixturesFS)
defer vem.Cleanup()

// Load entities from specific version
err = vem.LoadEntityVersion("001-add-fields")

// Generate schema from current entities
schema, err := vem.GenerateSchemaFromEntities()

// Generate migration SQL comparing with database
statements, err := vem.GenerateMigrationSQL(ctx, conn)

// Apply migration from current entities
err = vem.ApplyMigrationFromEntities(ctx, conn, "Add user fields")

// Migrate to specific version (load + apply)
err = vem.MigrateToVersion(ctx, conn, "002-add-posts", "Add posts table")
```

## Running Dynamic Tests

Use the scenario name printed by `list --dynamic` to select a run.
For example, select the basic path on PostgreSQL with
`ptah-integration-test --scenarios=dynamic_basic_evolution --databases=postgres`.
See the [integration guide](README.md) for database setup.

## Add a version or scenario

1. Choose the next unused numeric prefix in the fixture tree and give the
   directory a descriptive suffix. Define the entities for that version.
2. Run `TestFixtureVersions_HappyPath`. It parses fixtures for the built-in
   engines and lists the exceptions for YDB. Check that the new fixture runs
   on its intended engines.
3. For a new scenario, add its function and register it in `GetDynamicScenarios`.
   Give it a unique name and describe the actual migration path.
4. Update the expected registration count in
   `TestGetDynamicScenariosRegistersRunnableMetadata`. Run the test and
   confirm the name and description in `ptah-integration-test list --dynamic`.
