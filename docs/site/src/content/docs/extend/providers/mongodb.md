---
title: Configure the MongoDB provider
description: Install, select and verify the MongoDB executable provider, diagnose an absent or unusable installation, and find where the provider documents what MongoDB does in Ptah.
type: how-to
sourceMode: source-neutral
audience:
  - database-engineer
readerQuestion: "How do I install, configure and verify the MongoDB executable provider?"
goal: "Install the MongoDB provider and verify that Ptah selects it."
sourceOfTruth:
  - internal/providercatalog
  - internal/providerconfig
  - internal/providerinstall
  - internal/cli/providers
  - stokaro/ptah#4205
generated: false
searchAliases:
  - "MongoDB"
  - "MongoDB support"
overlaps: []
disposition: keep
---

Ptah serves MongoDB only through this optional provider. The `ptah`,
`ptah-compat` and `ptah-ls` binaries hold no MongoDB implementation. A schema
declares collections with their validators, indexes and views in HCL. The
provider inspects these objects, and plans and applies changes as native
MongoDB operations, not as SQL. It keeps the migration history and the
migration lock in the target database, and runs versioned migration files.

Use this page to install the provider, to select a reviewed build with a
manifest, and to correct a selection that reports a missing or unusable
installation. What MongoDB does in Ptah is the provider's to document; see
[Where the provider documents MongoDB](#where-the-provider-documents-mongodb).

## Support level

The provider is experimental and written in pure Go. Its releases need
provider contract 26.9 or a later 26.x; `ptah providers check` refuses a
provider the running Ptah cannot serve. The provider's tests run against
MongoDB 8.0 and 9.0, each as a standalone server and as a replica set.

The provider changes nothing through `mongos`, on a shard or config-server
member, on FerretDB, or at an address whose host names belong to Amazon
DocumentDB or Azure Cosmos DB. It still inspects them.

## Check availability

The official provider ID is `github.com/stokaro/ptah-mongodb-plugin`. Its designated repository
is [stokaro/ptah-mongodb-plugin](https://github.com/stokaro/ptah-mongodb-plugin).
The catalog recognizes `mongodb` as the engine name, with the alias
`mongodb+srv`, and `mongodb://` and `mongodb+srv://` as its URL schemes.

The provider is optional and installed separately from Ptah. Install the newest
release this Ptah can run with `ptah providers install mongodb`, or a chosen
one with `--version`. The
[install procedure](../../executable-providers/#install-an-official-provider)
covers how a release is chosen, the checks, and where the file is stored.
The [published provider releases](https://github.com/stokaro/ptah-mongodb-plugin/releases)
declare their minimum Ptah contract.

List the catalog without executing providers:

```console
ptah providers list --format json
```

The MongoDB entry reports its provider ID, repository and setup link. An empty
`installations` array means this invocation selected no manifest.

## Declare a trusted installation

When you have a compatible MongoDB provider artifact, verify its publisher and
checksum before authorizing it. Create an explicit manifest using the
[executable-provider procedure](../../executable-providers/#select-the-executable).
Set `provider_id` to `github.com/stokaro/ptah-mongodb-plugin` and declare the canonical engine
`mongodb` with the alias `mongodb+srv`, the scheme of an address that names a DNS seed list.

## Verify the installation

Check the copy that `ptah providers install mongodb` stored. It needs no manifest:

```console
ptah providers check --provider-engine mongodb --format json
```

It checks the executable against the SHA-256 in the install record, starts
it, and reports `"status": "compatible"`. With nothing installed it reports
`provider_missing`.

To check a manifest entry instead, given the reviewed manifest at
`providers.json`, run:

```console
ptah providers check --provider-config providers.json \
  --provider-engine mongodb --format json
```

A successful check reports `"status": "compatible"`. Read the
[verification contract](../../executable-providers/#check-the-installation)
before treating that result as database capability evidence.

## Resolve a refusal

With no configured installation, an explicit selection reports
`provider_missing`, engine ID `mongodb`, and this setup page. A disabled entry
reports `provider_disabled`. Missing executable bytes, checksum mismatches,
startup failures, and incompatible protocols have distinct codes.

Use the [failure reference](../../executable-providers/#resolve-failures) to
correct the reported installation state, then repeat the check above.

## Use the selected provider

Pass `--provider-config providers.json` to a native command that names a
database, and add `--provider-engine mongodb` when the command names no
`mongodb://` or `mongodb+srv://` URL. Such a URL needs neither flag once
`ptah providers install mongodb` has installed a release. An absent or failed
installation is refused: Ptah has no built-in MongoDB implementation to use
instead.

The URL path names the target database, and the provider requires it.
`authSource` names the database that holds the credentials and never stands in
for the target. The provider refuses
`mongodb://localhost:27017/?authSource=admin`, which names no target database.

The [native provider workflow](../../executable-providers/) describes inspection,
saved plans, application, and its protocol limitations. `ptah-compat` reads the
manifest from `PTAH_PROVIDER_CONFIG`, and the language server selects no
provider.

For a first result, save this schema as `schema.hcl`. It declares a `users`
collection with a validator and a unique index on `email`:

```hcl
mongodb_collection "users" {
  validator         = <<-EOT
    {"$jsonSchema": {"required": ["email"]}}
  EOT
  validation_level  = "strict"
  validation_action = "error"
}

mongodb_index "email_1" {
  collection = "users"
  unique     = true

  key {
    path = "email"
    kind = "ascending"
  }
}
```

Then plan, apply and read back the `app` database of a server you can reach.
MongoDB runs no transaction around a schema change, so each planned operation
is its own unit and `ptah schema apply` needs `--tx-mode none`:

```console
ptah schema apply --db-url mongodb://localhost:27017/app --schema-file schema.hcl --tx-mode none --dry-run
ptah schema apply --db-url mongodb://localhost:27017/app --schema-file schema.hcl --tx-mode none --auto-approve
ptah schema inspect --db-url mongodb://localhost:27017/app
```

Review the dry-run plan before applying it. For versioned migrations, the
provider runs files named `NNNNNNNNNN_<description>.up.mongodb.json`, which
hold schema operations and bounded document operations.

## Where the provider documents MongoDB

What MongoDB does in Ptah is the provider's to document: which declarations
describe collections, indexes and views, which operations a plan writes, which
changes MongoDB cannot make and the provider refuses, and how a migration file
is written. The pages below live in the provider's repository and are published
here with the release of the provider this documentation describes. They start
from these questions:

| Question | Provider page |
| --- | --- |
| How do I install the provider, connect and apply a first schema? | [Get started with the MongoDB provider](getting-started/) |
| How does an address reach MongoDB, which privileges does each workflow need, and where do the lock and the history live? | [Using the MongoDB provider with Ptah](usage/) |
| Which blocks declare collections, indexes and views, and which objects does a schema own? | [Declaring MongoDB objects](declarations/) |
| How does a plan rate its operations, and what do `NOT_APPLIED`, `PARTIAL` and `UNKNOWN` mean for a rerun? | [Migrations on MongoDB](migrations/) |
| Which units read and write documents in a migration file, and what bounds a write? | [MongoDB document operations](document-operations/) |
| How do I bring an existing database under Ptah? | [Adopt an existing MongoDB database](adopt-an-existing-database/) |
| How do I generate, extend and run a first migration file? | [Write a first MongoDB migration](first-migration/) |
| How do I change a field of the documents a collection already holds? | [Change a field with expand, backfill and contract](expand-backfill-contract/) |
| What can go wrong when an index changes? | [Change MongoDB indexes safely](index-changes/) |
| How do I finish a migration unit that stopped with an unknown outcome? | [Recover a stopped MongoDB migration](recover-a-stopped-migration/) |
| Which feature areas, changes and servers does the provider refuse? | [What the MongoDB provider refuses](limitations/) |
| How many commands does each workflow send to the server? | [MongoDB commands per workflow](performance/) |
