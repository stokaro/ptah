# Load an Ent schema with SQLite

## What this example demonstrates

Use an `external_schema` program in place of `src = "ent://ent/schema"`.
The loader reads the [Ent schema package](schema/user.go), creates it in
memory and writes SQLite DDL to standard output. It needs no generated client.

## Prerequisites

Install Go and place `ptah-compat` on `PATH`. The first run downloads the
dependencies pinned in this module. Review [atlas.hcl](atlas.hcl) and
[the loader](main.go) first. The compatibility command can run project
programs even in a dry run. The strict community profile refuses this source.

## Run

From the repository root, run the following commands.

```bash
cd examples/orm-loaders/ent
go mod download
go run -mod=readonly .
ptah-compat schema apply --env ent --dry-run
```

## Expected result

Both commands show a `users` table with an auto-incrementing primary key and
a unique index on `email`.

## Verify

Run `go test -mod=readonly ./...` in this directory. The test checks the DDL
produced from the fixture.

## Cleanup

Both SQLite databases live in memory. The programs close them when they exit.

## Learn more

To adapt the recipe, point the loader at your Ent schema package and keep
`src = data.external_schema.ent.url` in the environment. The SQL dialect must
match the target. See [ORM and external loaders](https://docs.ptah.run/edge/schema/orm-and-external/).
