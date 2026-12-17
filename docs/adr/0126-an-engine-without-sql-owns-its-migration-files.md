# ADR 0126: An engine without SQL owns its migration files

Status: Proposed

Contract: 26.8, 26.9

Deciders: Ptah maintainers

Issue: [stokaro/ptah#4205](https://github.com/stokaro/ptah/issues/4205)

Relates to: [ADR 0036](0036-a-provider-claims-yaml-entry-keys-and-hcl-blocks.md),
[ADR 0055](0055-a-provider-splits-a-migration-body-into-the-units-its-engine-runs.md)

## Context

The protocol already carries an engine that has no SQL. A model kind of the
engine describes each object as a native value, a read returns native objects,
a render returns native units, and `Execute` runs a unit whose body is an
`Envelope`. MongoDB is the engine that needs it: a collection, its validator
and its indexes are documents, and no statement creates them.

Where the contract still assumes SQL, it stops such an engine before the
engine reaches a database:

- the conformance suite requires `sql.analyze` of every provider by default,
  so a provider whose engine has no statement to analyze cannot pass it;
- an HCL claim has no attribute kind for a number, so `capacity = 1000` reaches
  the provider as text or not at all, and the host cannot refuse a string
  where the author has to write a number;
- a versioned migration file is SQL. `SplitMigration` returns SQL units, the
  host discovers `.sql` files only, and nothing writes a file of planned
  native units.

## Decision

### Engines without SQL are first-class

The SDK requires no SQL of an engine. `conformance.Config.RequiredFeatures`
and the default `-require` of `ptah-provider-conformance` list
`schema.inspect`, `schema.render` and `units.execute`. A provider that lists
`sql.analyze` is checked as before, wherever it lists it. The host requires
no `sql.analyze` either: an engine with neither it nor `lint.migrations`
registers no statement splitter, and `migrations lint` refuses such an engine
by name (stokaro/ptah#4205).

The SDK's validators accept an engine with no table and no SQL. The proof is a
provider program in `provider-sdk/integration/testdata/sdk-native-only`: one
native model kind, a top-level HCL block with a number, native reads, renders,
units, transactions, history, and a migration format of its own. It passes the
conformance suite with the default `-require`, offline and against a database.

### HCL numbers

`HCLSourceAttribute.Kind` gains `NUMBER`. The host evaluates the attribute and
sends it as `SourceValue.number`, the exact decimal text of the HCL number,
the form every other number of the source protocol takes. A null reads as an
absent attribute, so the host sends no entry for it. The provider parses the
text with the precision its model needs, which a binary float could not give
it.

`NUMBER` is a new value of an existing enum, so it is negotiated under the
two-way feature `source.hcl-numbers`. The provider lists it beside
`source.hcl`, and an engine lists it when one of its claims holds a `NUMBER`
attribute. A host that does not list the feature receives no claim that holds
one, and a model only those claims named loses HCL from its source formats: the
host then reads none of that model's HCL, rather than its blocks without their
numbers. HCL numbers extend HCL claims, so a host that lists the feature
without `source.hcl` negotiates neither. Both transport boundaries refuse a
fragment whose `NUMBER` attribute carries anything but a number, whether the
claim's own fragment or an index-kind fragment that reads the attribute.

### Engine-declared migration formats

An engine names the formats of its migration files in
`Engine.migration_formats`, under the two-way feature `units.migration-format`,
which requires `units.migration-split`. A format is its file-name extension,
the suffix after `.up.` or `.down.`, such as `mongodb.json`. An extension is
lower-case letters and digits in dot-separated segments, is declared once per
engine, and holds no `up` or `down` segment, so a file name states its
direction once. Its last segment is none of those the host reads in a
migration directory for itself: `sql` for the SQL form, `yaml` and `yml` for
migration tests, and `hcl` for Atlas tests and schema files. A file of the
format then never reads as one of them. An engine declares formats exactly when
it lists the feature, and a host that does not list both features receives
neither the feature nor the formats.

`MigrationFormat` holds the extension and nothing else:

- the version of a file's syntax belongs in the file, where the provider reads
  it with the rest of the body;
- each unit's `Envelope` carries its kind, schema version and model digest;
- the host hashes a file's bytes and reads each unit's `source` for partial
  hashes and failure records, so it needs no description of the syntax.

A field added later is a new field of the message, negotiated as any addition
is.

`SplitMigrationRequest.format` names the format of the body. Empty is the SQL
form, which keeps every rule of ADR 0055. For a declared format:

- the request carries no check assertion, because the format holds its
  assertions as units of its own;
- each unit sets exactly one of `sql` and the new `MigrationUnit.native`, an
  `Envelope` valid as `Execute`'s native unit;
- `source` stays required: the unit's own text as the file writes it;
- the placement rules do not change.

A unit of the SQL form never carries `native`. `MigrationUnit.native` is a
field beside `sql` rather than a `oneof` with it, so a provider that sets `Sql`
keeps compiling; the validators enforce that a unit holds one body.

### EncodeMigration and the round trip

`EncodeMigration` writes a file. The host sends an engine, a declared format,
a direction, a description of one line or none, and the plan's units in order,
each with SQL or a native body. The provider returns the complete body as
UTF-8 text, which the host writes byte for byte, or a refusal: an optional
change ID of a unit in the request and a one-line reason, with no body.

One law binds the two calls: `SplitMigration` of an encoded body, with the
format it was encoded in, returns units equal to the encoded ones, in order.
SQL compares as text and a native body as a Protobuf message.
`provider.ValidateMigrationRoundTrip` checks it, and a provider refuses to
encode a unit it cannot write back unchanged, such as a payload that is not in
its canonical form. A file of no units obeys it too, and the conformance check
`migrations.formats` encodes one for each declared format and direction,
requires the same body from every call and process, and requires its split to
hold no unit. The suite also splits back the body of each configured
`EncodeMigration` call, so a split that loses units fails it.

### Preconditions travel inside the native payload

A native unit often holds only on the object it was planned against: the
collection of a UUID, a validator of a version, a server of a version. Such a
precondition is part of the unit's payload, and the provider rechecks it when
`Execute` runs the unit. A precondition that no longer holds is the unit's
refusal: `NOT_APPLIED` when it is the first unit, and `PARTIAL` with the units
before it otherwise, as for any refused unit. The contract adds no
precondition field.

### A unit of unknown outcome is run again

Because the provider rechecks a unit's preconditions at `Execute`, a native
unit whose outcome is unknown can be sent again. The run that lost the answer
keeps the revision dirty, with the provider's reason when the result gave
one. `ptah migrations repair --resume-from N`, where N is the unit in doubt,
sends that unit again. The provider either continues it, from a checkpoint
of its own such as a resumable backfill, or refuses it as `NOT_APPLIED` with
its reason, and the host reports that refusal. A resume from another unit is
refused: an earlier one reruns a unit the revision records committed, and a
later one skips the unit in doubt.

This places an obligation on the provider: it refuses a rerun that could
repeat an effect. A unit whose second run would insert a document twice, for
example, carries a precondition that the first run makes false, or a
checkpoint that the second run reads.

A SQL statement carries no such check, so a SQL revision of unknown outcome
keeps its refusal: the operator reconciles the database and records the
result. `ptah migrations up --allow-dirty` resumes neither kind; for a native
revision it names the repair.

## Consequences

- A provider of an engine without SQL passes the conformance suite with the
  default requirements, and its description, reads, renders and units pass the
  SDK's validators on both transport boundaries.
- The host lists `source.hcl-numbers` and `units.migration-format`, reads HCL
  numbers, discovers files of each declared extension, writes them through
  `EncodeMigration` and runs them through `SplitMigration`. It requires no
  `sql.analyze` of an engine that has no SQL. It runs only native units from
  a file of a declared format: a split that returns a unit of SQL refuses the
  file before its first unit runs, naming the unit.
- A host built on an SDK older than contract 26.8 lists neither feature, so it
  receives no `NUMBER` claim and no migration format, and a provider that
  needs them sets its minimum contract to 26.8. Pre-v1, so no compatibility is
  owed.
- An interrupted native migration resumes through the provider. A provider
  that cannot tell whether a rerun repeats an effect refuses the rerun, and
  the operator reconciles the database by hand, as for SQL.
- Each provider owns the syntax of its files and keeps it stable: the bytes
  are hashed, so a provider that writes the same units differently changes
  the hash of every file it writes afterwards.

## Alternatives considered

- **One host-defined file format for every native engine**, such as the
  Protobuf JSON mapping of the units. The host could write it without a call,
  but the file would be the transport's encoding rather than the engine's
  language: unreadable to a reviewer of a MongoDB change, and bound to field
  names the protocol may rename. A provider can still choose such a format for
  its own engine.
- **Read a number as `TEXT`.** The provider would parse a string, and the host
  could not refuse `capacity = "1000"` where the author has to write a number,
  or tell that a number was written at all.
- **Make `sql` and `native` a `oneof` of `MigrationUnit`.** It states the
  exclusion in the schema, but it renames the Go field every existing provider
  sets, for a rule the validators already enforce.
- **A precondition field on `Unit`.** The host cannot interpret an engine's
  facts, so it would only carry them, and the provider has to recheck them at
  `Execute` anyway. A separate field would duplicate part of the payload,
  need a negotiation of its own, and allow a unit whose field and payload
  disagree.
- **A host-side encoder that joins unit sources.** A planned unit has no
  source until it is written, and only the provider knows how its units
  combine into one file.

## Units rendered for a migration file

Contract: 26.9

### Context

A provider plans a change with the preconditions the planned database gives
it. MongoDB binds a unit to a collection's UUID, and that is right for
`schema apply` and a saved plan: both must be refused when the collection was
dropped and created again since the plan was made. A versioned migration file
applies to any database at its version, so its units check an object by its
name and its expected definition, never by an identity the source database
gave it.

Nothing in a render request says the units are for a file. A provider that
binds identities could only remove the binding inside `EncodeMigration`, and
then the split of the body differs from the units the request carries, which
is what `provider.ValidateMigrationRoundTrip` refuses.

### Decision

`RenderRequest.Form` gains `FILE`. It asks for the units a migration file of a
format the engine declares holds: each unit's preconditions hold on any
database at the plan's version, with no binding to the identities of the
planned database's objects. A unit of the form is SQL or native, as a unit of
a declared format is. SQL text units for the SQL form stay under `TEXT`, and
`RenderRowWritesRequest.form` has no `FILE` form.

`FILE` is a new value of an existing enum, so it is negotiated under the
two-way feature `render.file-units`. The provider lists it beside
`schema.render` and `units.migration-format`, and so does each engine whose
formats hold its units; such an engine lists `units.migration-format` too. A
host that does not list both `units.migration-format` and
`units.migration-split` receives neither the formats nor the feature. The host
sends `FILE` only when both sides list the feature, and only where it renders
units for a migration file: `migrations generate`. Every other render keeps
the `ANY` form.

A provider that lists the feature renders `FILE` units, or refuses the batch
with a `RenderRefusal` of the reason `NO_FILE_FORM` that names the change it
cannot make portable, on one line, with no unit. The validators on both
transport boundaries hold the reply to that shape, as they hold a `TEXT`
refusal to `NO_TEXT_FORM`.

The round-trip law does not change. These obligations keep it exact:

- `EncodeMigration` never rewrites a unit. It writes each unit as the request
  holds it, or refuses one it cannot write back unchanged and names it.
- A provider that binds units to object identities lists `render.file-units`.
  Its encoder may refuse a unit that carries such a binding, and names it,
  rather than write the unit without the binding.
- The host renders the units of a migration file with `FILE`, and sends
  `EncodeMigration` the units that form returns.

The conformance check `migrations.file-units` holds a provider to them: for
each configured `Render` call whose engine lists the feature, it renders the
call again in the `FILE` form, requires a reply that passes the validator and
is the same each time, and encodes the units in each declared format and
direction and splits them back. An encoder that refuses a `FILE` unit fails
the check, and so does a split that differs from the encoded units. A render
that refuses a change by name passes. The test provider
`provider-sdk/integration/testdata/sdk-native-only` binds a resize or a drop
to a collection's UUID in the `ANY` form, leaves the UUID out in the `FILE`
form, and refuses to encode a unit that carries one.

### Consequences

- A file written from `FILE` units applies to every database at its version,
  and a plan for `schema apply` keeps the bindings that refuse a recreated
  object.
- A host of contract 26.8 sends no `FILE` form and encodes the units of the
  `ANY` form, which an encoder that refuses bound units refuses. A provider
  that needs the form to write its files sets its minimum contract to 26.9.
  Pre-v1, so no compatibility is owed.
- The host lists the feature and sends `FILE` from `migrations generate` when
  the provider and the engine list it. A `NO_FILE_FORM` refusal stops the
  generation, names the change and writes no file.

### Alternatives considered

- **Remove the binding inside `EncodeMigration`.** It needs no new field, but
  the body no longer splits into the units the request carried, so the law
  fails and nothing can tell a lossy encoder from a correct one.
- **Weaken the law to compare a portable projection.** The host cannot compute
  a projection of a native payload, so the law would become whatever the
  provider says, and the conformance suite could not check it.
- **Reuse `TEXT`.** `TEXT` asks for SQL statements; an engine without SQL has
  none, and an engine with SQL needs its text form for the SQL form.
- **A render call of its own for files.** It would repeat the request, its
  validation and its negotiation to carry one value the form already carries.
