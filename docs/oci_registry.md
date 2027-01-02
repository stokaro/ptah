# OCI Registry Artifacts

Ptah can publish migration directories and desired schemas as OCI 1.1
artifacts in a registry that accepts standard OCI manifests. The native Ptah
commands use the Docker credential store and do not require a Ptah account,
Atlas account, or Ptah-specific token.

The native commands take `oci://` references. `ptah-compat` also resolves
`atlas://` references against the registry you configure. Ptah does not implement
the Atlas Cloud API.

## Supported Workflows

| Workflow | Native command |
| --- | --- |
| Publish a migration artifact | `ptah migrations push <oci-reference>` |
| Reconstruct a migration directory | `ptah migrations pull <oci-reference> --output <dir>` |
| Publish to, read from or apply from object storage | `ptah migrations push` / `pull` / `up`, `ptah schema push` / `pull`, and every `--schema-file` with an `s3://`, `gs://` or `azureblob://` reference, and `--backup` on push and pull ([object storage](site/src/content/docs/operate/object-storage.md)) |
| Apply directly from OCI | `ptah migrations up --migrations-dir <oci-reference>` |
| Inspect or roll back against OCI migrations | `ptah migrations status` / `down --migrations-dir <oci-reference>` |
| Lint and optionally attach the report | `ptah migrations lint --migrations-dir <oci-reference> [--attach]` |
| Verify artifact integrity without a database | `ptah migrations validate --migrations-dir <oci-reference>` |
| Publish a desired-schema artifact | `ptah schema push <oci-reference>` |
| Write a canonical schema file | `ptah schema pull <oci-reference> --output schema.hcl` |
| Compare or check drift from OCI | `ptah schema compare` / `drift --schema-file <oci-reference>` |
| Render, export, or inspect an OCI schema | `ptah schema render` / `export` / `inspect --schema-file <oci-reference>` |
| Plan or apply a schema from OCI | `ptah schema plan` / `apply --schema-file <oci-reference>` |
| Generate a migration toward an OCI schema | `ptah migrations generate --schema-file <oci-reference>` |
| Plan and optionally attach the report | `ptah migrations plan --schema-file <oci-reference> [--attach]` |
| Attach a deployment report | Best-effort after a successful OCI-backed `migrations up` |
| List direct referrer metadata | `ptah oci referrers <oci-reference>` |
| Read an attached report's payload | `ptah oci fetch <oci-reference> [--type ...] [--digest ...]` |
| Pin a mutable tag to a digest | `ptah oci resolve <oci-reference>` |
| Read a manifest without downloading it | `ptah oci inspect <oci-reference>` |
| List the aliases a repository carries | `ptah oci tags <oci-reference>` |
| Promote without rebuilding | `ptah oci tag <oci-reference> <tag>...` |
| Promote into another repository | `ptah oci copy <source> <destination> [--recursive]` |
| Ask what the registry supports | `ptah oci capabilities <oci-reference>` |

Native lint and plan commands can publish referrer artifacts with `--attach`.
`ptah oci referrers` lists direct referrer metadata, with filters for Ptah lint,
plan, and deployment reports, and `ptah oci fetch` returns the payload behind a
descriptor — so a report Ptah published is a report Ptah can read back, without
ORAS or a raw registry call.

`fetch` never guesses which attachment was meant. One candidate is fetched;
several are refused with their digests printed, so a pipeline that would have
silently taken "the latest" fails while its author is watching. Narrow with
`--type`, or name one exactly with `--digest`. The same rule governs the files
inside the chosen referrer: one is written, several require `--file`. `referrers`
and `fetch` read an `oci-layout://` directory by the same rules, so a report that
travels with its artifact is readable without a registry.

`resolve` prints the pinned reference a tag currently names, which is the first
half of the operation that makes a deployment reproducible — record the digest
once, then pass it to every later step instead of resolving the tag again at
each one:

```bash
DIGEST=$(ptah oci resolve "oci://ghcr.io/acme/app-migrations:latest")
ptah migrations up --db-url "$DATABASE_URL" --migrations-dir "$DIGEST" --verify-sum
```

`inspect` reads the manifest and stops there: artifact type, subject,
annotations, and each file layer's name, media type, size, and digest, with no
file downloaded. It also reports how each referrer was discovered, which is the
one fact the other verbs cannot show. See
[Referrer discovery guarantees](#referrer-discovery-guarantees) for what the
`durable-tag` value means for clients other than Ptah.
`api` identifies the registry endpoint and `both` includes Ptah's durable
tag as well. A fallback OCI index stored under a tag appears as `tag-schema`
or `tag-schema+durable-tag`. Neither proves that the registry serves the API.

On push, Ptah checks each file by digest and skips blobs the destination
already holds. Retry an interrupted push with the same files to send only
the missing blobs. Push and pull allow two minutes per step. Each completed
file starts a fresh interval. A deadline set by the caller still applies to
the entire transfer.

## Promotion

`build -> staging -> production` does not need a rebuild, and should not have
one. A push creates an immutable artifact **and** moves aliases in the same
operation, so promoting through it re-derives content that was already
reviewed: what reaches production is an artifact equal to the reviewed one
rather than the same one.

Moving the alias keeps the digest identical by construction:

```bash
DIGEST=$(ptah oci resolve "oci://ghcr.io/acme/app-migrations:latest")
ptah oci tag "$DIGEST" staging
# after the staging soak, the same bytes are promoted again
ptah oci tag "oci://ghcr.io/acme/app-migrations:staging" production
```

Aliases move one at a time. If a later one fails, the error lists the tags
that already moved. For `ptah oci copy`, this includes the destination tag
and each successful `--tag` in order. Check that list before you retry.

Crossing a repository boundary is `copy`:

```bash
ptah oci copy --recursive \
  "oci://ghcr.io/acme/app-migrations:v20260728153000" \
  "oci://registry.internal/acme/app-migrations:production"
```

`--recursive` carries the artifact's referrers with it. For each registry
artifact, it combines the registry index and Ptah's durable tags, as
`ptah oci referrers` does. Without it the copy
arrives with its lint results, plans, deployment reports, and signatures left
behind in the source repository — the promotion succeeds and silently loses the
evidence it was promoted on. A digest destination is refused: a digest names
content that already exists, so there is nothing for a copy to create there.

## Verifying an artifact before it is applied

A digest proves two artifacts are the same bytes. An integrity sum proves a
migration directory is internally consistent. Neither answers whether these
bytes should be applied to your database: rewriting a migration and rehashing it
produces an artifact that passes both and applies at exit 0.

```bash
ptah oci verify "oci://ghcr.io/acme/app-migrations@sha256:..." --policy policy.yaml
```

```yaml
version: 1
require_digest_pin: true
artifact_types:
  - application/vnd.stokaro.ptah.migrations.v1
require_annotations:
  - org.opencontainers.image.source
  - org.opencontainers.image.revision
require_signature: true
```

Every field is a refusal that was opted into, and a policy declaring no
requirement is rejected rather than accepted: not passing a policy and passing
an empty one are different mistakes, and only the second leaves someone
believing they have a gate. An unknown field or an unknown version is refused
too, because a gate that silently ignores rules it does not understand is worse
than no gate.

Place all policy settings in one YAML document. Each `signature_artifact_types`
entry must be nonempty and requires `require_signature: true`.
A nonempty list replaces the default referrer types.

- `application/vnd.dev.cosign.artifact.sig.v1+json`
- `application/vnd.cncf.notary.signature`
- `application/vnd.dev.sigstore.bundle.v0.3+json`

For the Sigstore bundle type, Ptah also requires the descriptor annotation
`dev.sigstore.bundle.content=message-signature`. A DSSE attestation or
a bundle without this annotation cannot satisfy the requirement. A standalone
cosign 2 `sha256-<digest>.sig` tag is outside referrer discovery.

The report lists every failed requirement. When you supply a tag, Ptah looks
up signatures by the digest of the manifest it inspected. Moving the tag
during verification cannot change the subject of that report. Use the
reported digest when you apply the artifact.

:::caution
`require_signature` checks that a signature is **attached**. It does not verify
one: no key is loaded, no identity is checked, no cryptography runs. Signing and
cryptographic verification stay with cosign or Notation, which own the trust
material. The check earns its place because the failure it catches is the common
one — a pipeline that was meant to sign and did not — but it must not be read as
authenticity.
:::

## Air-gapped environments

An `oci-layout://` reference addresses an OCI image layout on disk instead of a
registry, and either side of a copy may be one. That is what an air-gapped
environment has instead of a network: export on one side of the gap, carry the
directory across, import on the other.

```bash
# outside the gap
ptah oci copy --recursive \
  "oci://ghcr.io/acme/app-migrations:v20260728153000" \
  "oci-layout:///media/transfer/app-migrations:v20260728153000"

# inside it
ptah oci copy --recursive \
  "oci-layout:///media/transfer/app-migrations:v20260728153000" \
  "oci://registry.internal/acme/app-migrations:production"
```

The digest is preserved across the gap, so what arrives is the artifact that was
reviewed rather than one equal to it. The directory doubles as a release bundle,
a registry backup, and a deterministic fixture for a test that must not depend
on a server being up. A layout with no tag in the reference uses `latest`, and a
destination directory that does not exist is created. A command that reads a
layout never creates one: a directory that is missing, or that holds no image
layout, is an error that names it. Check that the transfer medium is mounted.

The verbs that look at an artifact before it is used read the layout directly,
so it can be checked before anything is imported:

```bash
ptah oci tags "oci-layout:///media/transfer/app-migrations"
ptah oci inspect "oci-layout:///media/transfer/app-migrations:v20260728153000"
ptah oci verify "oci-layout:///media/transfer/app-migrations:v20260728153000" --policy policy.yaml
```

`ptah oci resolve` and `ptah oci tag` take a layout too. The answers are those
of a registry that holds the same artifact, with one difference. A layout
reference selects by tag only, so it has no pinned form. `resolve` prints the
digest alone, its JSON document and that of `inspect` have no
`pinned_reference`, and `verify` refuses a layout under `require_digest_pin`.
`ptah oci reindex` and `ptah oci capabilities` are about registry features and
refuse a layout.

## Repairing referrer discovery

A registry that gained the referrers index *after* Ptah published through its
durable tag holds attachments no other OCI client can find, and nothing about
the artifact says so.

```bash
ptah oci reindex "oci://ghcr.io/acme/app-migrations:latest"
```

Republishing the manifest repairs it: the content is byte-identical, so the
digest does not move, and a registry serving the index builds the entry when it
receives a manifest carrying a subject. The pass ends by asking the registry
again, because a registry that accepted the manifest and built no entry looks
exactly like one that did until somebody checks; anything still missing is
reported as unrepaired and the command exits nonzero.

It is a separate verb rather than something a publish does. The repair changes
someone else's registry state, and a publish that silently rewrote history would
be doing work nobody asked for on artifacts they may not own.

## Reaching a private registry

`ptah oci login` uses the same TLS settings as push and pull. For a private
certificate authority, set `PTAH_OCI_CA_FILE` before you log in.

| Variable | What it carries |
| --- | --- |
| `PTAH_OCI_CA_FILE` | A PEM bundle trusted **in addition to** the system roots |
| `PTAH_OCI_CLIENT_CERT` | The certificate presented for mutual TLS |
| `PTAH_OCI_CLIENT_KEY` | Its private key |

Supply a regular PEM file of at most 4 MiB with at least one certificate.
Ptah refuses the entire file if any block is damaged or contains anything
other than a certificate. The error identifies the file and block number.

The authority is added to the system roots rather than replacing them: naming
an internal authority means "trust this as well", and replacing the pool would
break every other registry the same run talks to, as a failure that names no
cause. The mutual-TLS pair must be complete — setting one without the other is
refused, because half a credential authenticates nothing and the run would
otherwise fail later at the registry with an error about authorization rather
than about configuration.

There is no password FLAG and there will not be one. A credential passed on a
command line lands in shell history and in the process list of every user on the
machine. That rule is about argv, and only about argv: `ptah oci login` reads
the password from the terminal or from standard input, and `PTAH_OCI_PASSWORD`
lives in neither place.

## What a published artifact records about itself

A digest says two artifacts are the same bytes. It does not say which commit
they came from, which pipeline ran, or which Ptah wrote them — the questions
asked when a deployment is being explained rather than performed. Every push
records what the run knows:

| Annotation | Source |
| --- | --- |
| `org.opencontainers.image.source` | `PTAH_OCI_SOURCE`, else the GitHub server and repository |
| `org.opencontainers.image.revision` | `PTAH_OCI_REVISION`, else `GITHUB_SHA` |
| `io.stokaro.ptah.build-run` | `PTAH_OCI_BUILD_RUN`, else `GITHUB_RUN_ID` |
| `io.stokaro.ptah.version` | The publishing Ptah's own version |

If neither revision variable is set, the artifact carries no source revision.
A verification policy that requires it fails. The commit used to build Ptah
identifies the publishing tool alone.

Read the annotations with `ptah oci inspect`. A value the command was given always
wins over one inferred from the environment: the caller knows what it is
publishing, and the environment only knows what ran.

## Choosing how referrers are published

Two mechanisms make an attachment discoverable and they do not have the same
reach. The referrers index defined by the distribution specification is what
every conformant client reads. Ptah's content-derived durable tag is readable
by Ptah and by anyone who knows the naming rule, which in practice means Ptah.

`PTAH_OCI_REFERRER_POLICY` decides which one an attachment gets:

| Value | What it does |
| --- | --- |
| `auto` (default) | Asks the registry and uses the index where it exists, the durable tag where it does not |
| `api` | Uses the index and does not write the durable tag; a registry without the index fails the publish |
| `required-api` | Asks first, so a registry without the index fails **before** anything is written |
| `tag` | Writes the durable tag alone, for a registry whose index is present but wrong |

It is an environment variable rather than a flag because the decision belongs to
the pipeline rather than to one command. Every verb that attaches something —
`migrations lint --attach`, `migrations plan --attach`, the deployment report
after `migrations up` — has to make the same choice, and a flag that only some
of them carry is a guarantee with holes in it. Export it once:

```bash
export PTAH_OCI_REFERRER_POLICY=required-api
ptah migrations lint --migrations-dir "$MIGRATIONS" --attach
```

`required-api` is the setting an audit trail needs, and the difference between
it and `api` is when the refusal happens. Both demand the index; only
`required-api` asks before the artifact exists, so a pipeline that must not
publish an undiscoverable attachment never publishes one and has nothing to
clean up.

The index policies deliberately do **not** also write the durable tag. A tag
written beside an index the operator demanded would make a failed guarantee
read as a satisfied one on the next listing, which is the failure this policy
exists to prevent.

To confirm publication, Ptah resolves the new tag or looks for the digest
in the index. It stops at the matching entry. The limit on listing a whole
collection does not limit this check. If confirmation fails, the error names
the stored digest. Check that digest before you retry.

## Asking the registry what it supports

```bash
ptah oci capabilities "oci://ghcr.io/acme/app-migrations:latest"
```

Ptah's own discovery works whether or not the registry answers that API,
because it publishes referrers two ways and merges them on read. Cross-client
discovery is the part that depends on the registry, and this is how to find out
rather than assume: the question is put with the client pinned to the referrers
API, so a success cannot have come from the tag-schema fallback. A refusal
naming the API as unsupported is the registry saying no; a failure to ask is
reported as an error rather than folded into a no.

## OCI Reference Syntax

Ptah accepts these forms:

```text
oci://registry.example/team/repository
oci://registry.example/team/repository:tag
oci://registry.example/team/repository@sha256:<64-lowercase-hex-characters>
oci://registry.example/team/repository:tag@sha256:<64-lowercase-hex-characters>
```

`ecr://` in place of `oci://` names a repository in a private Amazon ECR registry
and signs in with the AWS credential chain instead of a registry login. It takes
an optional `?role_arn=<role ARN>` behind the tag or the digest. See
[Store artifacts in Amazon ECR](site/src/content/docs/operate/amazon-ecr.md).

An unqualified reference resolves to `:latest`:

```text
oci://ghcr.io/acme/app-migrations
oci://ghcr.io/acme/app-migrations:latest
```

Those references are equivalent when pulling.

Tags are movable registry pointers. A digest selects an immutable manifest and
is the only mechanically immutable deployment pin:

```text
oci://ghcr.io/acme/app-migrations:v20260728153000
oci://ghcr.io/acme/app-migrations@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

A reference may carry a tag and a digest together, which is what a promotion
pipeline emits — "the artifact we call `:release`, resolved to these bytes":

```text
oci://ghcr.io/acme/app-migrations:release@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

The digest decides which bytes are fetched, exactly as with every other OCI
client when the two disagree. The tag is carried for readability and is echoed
back in the canonical form; it never selects content and never softens the pin.
Because the reference is digest-pinned, pushing to it is rejected exactly as
pushing to a bare `@sha256:` reference.

The pin is enforced, not merely recorded. Ptah asks the registry for the
manifest by digest and verifies the bytes it receives against that digest
before anything is read out of the artifact, so a repointed tag cannot smuggle
other content in behind a reference that names one. A digest the registry does
not serve fails; it never falls back to the tag written beside it.

`migrations up`, `migrations status`, `migrations down`, `migrations pull`, and
`lint` accept every form above. `migrations hash` does not accept any `oci://`
reference: it writes the integrity file back into the directory it hashed, and
a registry artifact is immutable content addressed by its own digest. Hash the
local directory and publish the result.

A sum file carries different weight depending on which of those you applied. A
sum verifies a directory against the sum stored beside it; for an OCI artifact
that sum travels inside the artifact. Anyone who can push to the repository can
rewrite the migrations, rehash them, and repoint a tag, and the verification
still passes. So a sum over a tag-resolved artifact proves internal
consistency, not that the bytes are the reviewed ones. `ptah migrations up`
says so out loud: when a sum verifies over a tag-resolved artifact it prints
the digest the tag resolved to and the `@sha256:` reference that pins it. A
digest reference already names exact bytes and gets no such line.

Every push applies:

- the tag in the positional reference;
- every repeatable `--tag` value;
- `latest`, only with `--latest`;
- a collision-resistant version tag generated as
  `vYYYYMMDDhhmmss-<random-base32>` in UTC, only with `--generated-version`, or
  the value supplied with `--version` whenever one is given.

Creating an immutable artifact and moving a mutable alias are two operations,
and a publish that did both was performing the second — promoting the build it
had only now created — without being asked. The alias moves are therefore opt-in, and
promotion has its own verbs: `ptah oci tag` and `ptah oci copy`. This also makes
a publish work under a registry policy that forbids moving tags, which the old
shape could not.

Duplicate tags are collapsed. Before moving any tag, Ptah rejects a generated
or explicit version tag that already resolves to different content. Generated
tags include cryptographic randomness to avoid same-second collisions.
Positional, `--tag`, and `latest` aliases remain movable.

The write-once check is a client-side preflight, so two concurrent writers can
still race when an explicit `--version` is reused. Configure immutable-tag
policy in the registry for version-tag prefixes when concurrent publishers are
possible. For a hard pin, take the pinned reference from `--format reference`
or `--format json` rather than reading `Digest:` out of the receipt. Pushing to any
reference carrying an `@sha256:` digest is rejected, including the
`:tag@sha256:` form. If a later tag update fails after earlier tags moved, Ptah reports
the manifest digest, completed tags, and failed tag instead of presenting the
operation as having no externally visible effect.

References cannot contain embedded credentials, query strings, fragments,
escaped path separators, surrounding whitespace, or uppercase repository
components.

## Authentication And Transport Security

Ptah resolves a registry challenge through three sources, in this order: the
environment, Ptah's own credential store, and Docker's credential
configuration. A later source answers only when the ones before it hold nothing
for that registry, so a credential that works today keeps working. An `ecr://`
reference asks none of them: it signs in with the AWS credential chain.

### `ptah oci login`

Ptah needs no Docker installation to authenticate:

```bash
ptah oci login ghcr.io
ptah migrations pull \
  oci://ghcr.io/acme/app-migrations:stable \
  --output ./migrations
```

The credential is checked against the registry before anything is written, so a
typo fails at login rather than at the next push. It is stored in Docker's
configuration format at `~/.ptah/registries.json`, in a directory only its owner
can read. A platform credential helper is used when one is available; otherwise
the credential goes into the file and the command says so:

```console
$ ptah oci login registry.internal:5000 --username deploy --password-stdin < ~/secret
Logged in to registry.internal:5000
Credential stored in plaintext at ~/.ptah/registries.json, because no
platform credential helper accepted it.
```

Set `PTAH_OCI_CREDENTIAL_STORE=file` to keep the credential out of the platform
keychain. An empty value selects the default. Ptah rejects other values
before it opens a store. `ptah oci logout <registry>` removes what Ptah stored,
and leaves a credential placed by `docker login` alone.

### Credentials from the environment

A CI runner should not need a login step, a keychain, or a config file:

| Variable | Meaning |
| --- | --- |
| `PTAH_OCI_USERNAME` | Registry username. |
| `PTAH_OCI_PASSWORD` | Registry password, used with `PTAH_OCI_USERNAME`. |
| `PTAH_OCI_TOKEN` | Registry identity token, used on its own. |
| `PTAH_OCI_REGISTRY` | Restricts the above to one registry host, compared ignoring ASCII case only; a host with a byte outside printable ASCII never matches. Unset, they answer for every registry. |
| `PTAH_OCI_CONFIG` | Moves Ptah's credential file. |
| `PTAH_OCI_CREDENTIAL_STORE` | `file` keeps the credential out of the platform keychain. |

A username without a password, or a password without a username, is a
configuration error and stops the run:

```console
error: ... failed to resolve credential: PTAH_OCI_USERNAME is set and PTAH_OCI_PASSWORD
is not: set both, or unset PTAH_OCI_USERNAME to use a stored credential
```

It deliberately does not fall through to the stored credentials. A runner that
meant to authenticate as one account would otherwise authenticate as whichever
account those hold — or anonymously — and the only symptom would be an
authorization message about the registry.

For Docker Hub, `PTAH_OCI_REGISTRY=docker.io` and
`PTAH_OCI_REGISTRY=registry-1.docker.io` select the same credential.

Set `PTAH_OCI_REGISTRY` when a job talks to more than one registry, so a
credential for one is not offered to the other.

### `docker login`

Ptah detects platform helpers when saving credentials. Reads use only
helpers configured in `credsStore` or `credHelpers`. If a configured helper
fails, fix its configuration before retrying. To use file storage instead,
remove that helper setting in Ptah's configuration and log in again with
`PTAH_OCI_CREDENTIAL_STORE=file`.

Docker's credential configuration is still read, credential helpers included,
and `DOCKER_CONFIG` is still honored:

```bash
docker login ghcr.io
ptah migrations pull \
  oci://ghcr.io/acme/app-migrations:stable \
  --output ./migrations
```

The client honors:

- `DOCKER_CONFIG`;
- the default Docker `config.json`;
- a configured `credsStore`;
- per-registry `credHelpers`.

Do not put a username, password, or token in an `oci://` reference. Ptah rejects
embedded user information.

HTTPS is the default. `--plain-http` disables transport encryption and must be
limited to an explicitly trusted local registry, such as a disposable
`localhost` registry used by tests. Do not use it for GHCR, ECR, GAR, Harbor,
Docker Hub, or a production registry. The flag is available on every command
that resolves an `oci://` source, including lint, plan, `schema inspect`, and
`oci referrers`. That is not maintained by hand: a test walks the built command
tree and requires each command whose `--schema-file` reaches the OCI loader to
register `--plain-http`, then drives it against a registry, because a flag that
parses and is dropped would satisfy a registration check while leaving the
command exactly as unreachable as before.

Registry operations and Docker credential-helper lookups have a two-minute
default deadline, with shorter dial, TLS-handshake, and response-header
deadlines.

### Identity, integrity, and authenticity

An OCI `@sha256:...` reference identifies exact bytes. It does not identify who
published those bytes. Likewise, `ptah.sum` and `atlas.sum` detect changes
inside a migration directory; they are not signatures and do not establish a
publisher identity. Ptah does not currently verify artifact signatures.

Protect production repositories with registry access controls, limit push
permission to trusted automation, and promote digest allowlists through the
deployment system. Use a registry-native signature policy when publisher
authenticity is required.

Treat attached reports according to their contents. Deployment reports are
deliberately redacted. A `plan.json` report includes schema fingerprints,
dialect and capability metadata, object names, risk assessments, and generated
SQL statements, so its repository may require the same confidentiality as the
schema and migrations.

## Publish And Consume Migrations

Create and verify the integrity file before publishing:

```bash
ptah migrations hash --migrations-dir ./migrations

ptah migrations push \
  oci://ghcr.io/acme/app-migrations \
  --migrations-dir ./migrations \
  --dir-format ptah \
  --verify-sum \
  --tag stable
```

`migrations push` captures the files Ptah uses for a migration run:

- SQL files;
- `ptah.sum` or `atlas.sum`;
- `.ptah-lint.yaml`.

Unrelated files in the source directory are not included. The artifact records
the migration directory format and stores each captured file as its own OCI
layer. `--dir-format` accepts `auto`, `ptah`, or `atlas`.

`--verify-sum` is opt-in. When enabled, the push fails before registry upload if
the required `ptah.sum` or `atlas.sum` is missing, changed, or otherwise
invalid. On `push` the directory being verified is the local one the author
controls, so the check has the full weight of a reviewed working tree behind
it. On `up` the same flag verifies a pulled artifact against the sum shipped
inside it; see the tag-versus-digest note above for what that does and does not
establish.

By default the command prints a receipt with the canonical reference, manifest
digest, version tag, and all applied tags. `--format reference` prints only the
pinned reference of the manifest the push wrote, and `--format json` prints one
document with that reference, the digest, media type, size, artifact type, tags
and version. `schema push` takes the same flag. Both formats build the reference
from the manifest the push wrote. A later tag lookup can return another digest.
On failure, `--format reference` leaves standard output empty. With
`--format json`, a failed push writes a [failure document](exit_codes.md#why-a-command-failed)
there. The fields for a successful push are listed
in [Read the result of a push from a
script](site/src/content/docs/operate/oci-registry.md#read-the-result-of-a-push-from-a-script).

Pin the digest when promoting the exact bytes to another environment:

```bash
MIGRATIONS=oci://ghcr.io/acme/app-migrations@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

ptah migrations status \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --format json

ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --verify-sum
```

The same direct source works with rollback:

```bash
ptah migrations down \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --target 5 \
  --confirm
```

For `up`, `status`, and `down`, the artifact is pulled into an immutable
in-memory filesystem and passed to the existing migration engine. An explicit
`--dir-format` must match the format recorded in the artifact. The
`up --verify-sum` gate verifies the pulled files against the sum that traveled
with them, before opening the database. Applied to a digest reference, that
gate covers exactly the bytes named on the command line. Applied to a tag, it
covers whatever the tag resolved to at pull time, and `up` prints that digest
alongside the `@sha256:` reference to pin it.

`ptah migrations push --store-schemas --shadow-db <url>` replays the directory once
and adds the schema of each version to the artifact, in a layer with the media type
`application/vnd.stokaro.ptah.migration.schemas.v1+json.zst`. `ptah migrations drift`
and `ptah migrations up --check-drift` then compare a database with the stored schema
of its applied migrations. Where none stands for a replay, they ask for a shadow
database. A Ptah release that does not know this layer refuses the artifact with
`unexpected OCI artifact type: file "ptah-schemas.json.zst"`, in every command that
pulls it. Upgrade the readers first, runner images included. See
[Check drift without a shadow database](site/src/content/docs/versioned/stored-schemas.md).

To reconstruct the captured directory:

```bash
ptah migrations pull \
  "$MIGRATIONS" \
  --output ./pulled-migrations
```

The destination path must be absent. Ptah stages the files and renames them
into place so a failed pull does not leave a partial directory. Any existing
file, symlink, or directory, including an empty directory, is rejected without
being overwritten.

`--skip-validation` writes the directory without reading it as migrations, for a
step that holds registry credentials and must not report what an artifact says.
A file the format does not read is then reported by the next command that reads
the directory. The manifest, artifact type, migration-format annotation, layer
media types, sizes, digests, file names and paths are still checked, every entry
has to be a regular file, and an artifact with no migration file, in SQL or in
an engine's own format, is still refused, because an empty directory would read
as a history with nothing to apply. Standard
output adds a line saying the directory was not validated, `--format json` adds
`"unvalidated": true`, and a Git or HTTPS reference refuses the flag.

## Deployment Reports

After a successful OCI-backed `ptah migrations up`, Ptah attempts to attach a
`deployment.json` artifact as a referrer of the exact migration manifest digest
that was pulled. A report is attempted only when:

- the source was an OCI migration artifact;
- pending migrations were applied;
- the run was not a dry run;
- migration execution and final status inspection succeeded;
- `--skip-report` was not set.

The report records a generated deployment ID, the immutable migration artifact
digest, database dialect, before and after versions, the versions actually
added to committed revision state, UTC timestamps, and a `succeeded` outcome.
Its schema deliberately has no fields for database URLs, hostnames, environment
values, local paths, SQL text, or credentials. Failed migrations do not publish
a report.

Environments that apply the same digest attach their reports to the same
artifact. `--deployment-label` says which report belongs to which environment:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --deployment-label prod
```

The report then has `"deployment_label": "prod"`, and its manifest has the
annotation `io.stokaro.ptah.deployment-label`, so
`ptah oci referrers --type deployment` prints the label without a fetch of each
report. A label is a lowercase letter and up to 31 lowercase letters, digits,
hyphens or underscores. Anything else, a URL among it, is refused before the run
opens the database. The name of a selected `--env` is not used as a label: it is
free text of the project, and the registry can have other readers. A run without
the flag records no label. A typed label on a run that attaches no report, one
with `--skip-report` or a local directory, is refused. `PTAH_DEPLOYMENT_LABEL`
sets the label for a whole job and refuses no such run.

Reporting is best-effort. If the migration succeeds but the report cannot be
attached, Ptah prints a warning and the migration command still succeeds. Use
`--skip-report` when the registry is read-only, referrer writes are prohibited,
or deployment reporting is intentionally handled elsewhere:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --verify-sum \
  --skip-report
```

## Attach Lint And Plan Reports

Lint directly from an OCI migration artifact:

```bash
ptah migrations lint \
  --migrations-dir "$MIGRATIONS" \
  --dialect postgres \
  --format json
```

Add `--attach` to publish the canonical `lint.json` report as a referrer of the
exact migration manifest digest resolved by the command:

```bash
ptah migrations lint \
  --migrations-dir "$MIGRATIONS" \
  --dialect postgres \
  --format json \
  --attach
```

`--attach` requires an OCI `--migrations-dir`. OCI lint sources do not support
`--git-base`, because the registry artifact has no local Git history.
The attachment is published before the command applies its normal lint failure
threshold, so a report with findings can be stored even when lint subsequently
exits with its negative-result code.

Plan a migration from exactly one OCI desired-schema artifact and attach the
canonical `plan.json` report to that schema digest:

```bash
SCHEMA=oci://ghcr.io/acme/app-schema@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

ptah migrations plan \
  --schema-file "$SCHEMA" \
  --db-url "$DATABASE_URL" \
  --format json \
  --attach
```

For plan attachment, the desired state must be exactly one OCI
`--schema-file`; combining it with local files, Go roots, or external schema
commands makes the attachment subject ambiguous and is rejected. Planning
without `--attach` can still use OCI schema artifacts in a composite desired
schema.

The attached plan is bound to the desired artifact digest and a SHA-256
fingerprint of the complete live schema used as current state. It also records
the dialect, selected schemas, effective capability set, and statement
assessments. Consumers can therefore detect that a plan was produced for a
different desired artifact or current database state.

Lint and plan attachments are explicit command outputs, not best-effort audit
metadata. If publication fails, the lint or plan command fails. Use
`--plain-http` only when the OCI source is in an explicitly trusted local
registry.

### Referrer discovery guarantees

Ptah publishes ordinary OCI subject manifests. When the registry implements the
OCI Referrers API, that API is the authoritative concurrent index. When it does
not, ORAS writes the standard referrers tag-schema index and Ptah also writes a
unique content-derived tag for each attachment. `ptah oci referrers` merges and
validates both sources, so concurrent Ptah processes cannot lose attachments by
overwriting one shared fallback index.

The content-derived tags are a Ptah discovery extension. Other OCI clients that
read only the standard tag-schema index may miss an entry after concurrent
cross-process publication. Use a registry with the native Referrers API when
complete cross-client audit discovery is required.

## List Referrer Metadata

List every direct referrer attached to a migration or schema artifact:

```bash
ptah oci referrers "$MIGRATIONS"
```

Filter to one Ptah report type and request machine-readable output:

```bash
ptah oci referrers "$MIGRATIONS" --type lint --format json
ptah oci referrers "$SCHEMA" --type plan --format json
```

`--type` accepts `all`, `lint`, `plan`, or `deployment`; `all` is the
default. `--format` accepts `text` or `json`; `text` is the default. The command
lists direct referrer descriptors. Text output includes digest, artifact type,
media type, and size; JSON output also includes annotations when present. It
does not download or interpret report payloads.

The subject uses the same `oci://` rules as every other OCI command. An
unqualified subject resolves to `:latest`, a tag resolves to its current
manifest, and a digest selects an immutable subject. Use a digest when the
listing must refer to the exact artifact used by a deployment, lint run, or
plan. Authentication comes from Docker's credential configuration, HTTPS is
the default, and `--plain-http` is only for an explicitly trusted local
registry.

## Publish And Consume Schemas

Publish from Go annotations:

```bash
ptah schema push \
  oci://ghcr.io/acme/app-schema \
  --root-dir ./models \
  --tag stable
```

Publish from one or more YAML, HCL, or SQL files:

```bash
ptah schema push \
  oci://ghcr.io/acme/app-schema \
  --schema-file ./schema.sql \
  --dialect postgres
```

Publish the release assertions beside the schema:

```bash
ptah schema push \
  oci://ghcr.io/acme/app-schema \
  --schema-file ./schema.sql \
  --dialect postgres \
  --checks ./release-checks.sql
```

Ptah resolves and merges the selected desired-schema sources, then renders one
canonical `schema.hcl` layer, and a `managed-data.json` layer beside it when the
schema declares reference data. The HCL keeps the keys, comparison mode
and row limit. For inline rows, the artifact names `managed-data.json` as
the file. The layer holds the row values for every declared table.

Ptah refuses publication if it cannot represent the schema without loss.

- a managed-data declaration whose row file was never read is rejected, so a
  table is never published with no rows;
- a managed-data declaration whose row file is outside the project is rejected,
  so a schema cannot carry a file off the machine;
- a row that does not declare its key columns, declares one as null, or repeats
  the key of another row is rejected before any database sees it;
- role passwords are rejected;
- a literal password or secret key in the engine, the settings or the view query
  of a ClickHouse schema is rejected, such as the last argument of
  `MySQL('host:3306', 'db', 't', 'user', 'password')`. The error names the table
  or view and not the secret. Keep the credentials in a named collection on the
  server and declare `MySQL(my_collection, table = 't')` in their place, which is
  published;
- any lossy renderer diagnostic rejects the artifact;
- the generated HCL must preserve each managed table's keys, mode and
  `max_rows` limit when parsed and render back to identical canonical bytes.

For MySQL and MariaDB, the artifact carries a column's `ON UPDATE` and
character set and a full-text index's parser in platform overrides.
An SQL Server identity with a seed and an increment records its default
generation mode explicitly. A mismatch reports the first differing line
without printing the values.

No partial or best-effort schema artifact is pushed.

Ptah knows the credentials of a role and those that the ClickHouse integrations
take: MySQL, PostgreSQL, MongoDB, Redis, S3 and the storage that shares its
arguments, Azure Blob Storage, `remote`, `disk(...)`, URL headers, addresses with
a password, and settings such as `rabbitmq_password` and `nats_url`. A password
that an expression such as `concat('a', 'b')` builds is found too. A parameter of
an address counts by its name, and one named only `key` or `sort_key` is
published.

Ptah searches the view queries and the release checks of a ClickHouse schema
only, because another engine may have a function called `remote`. Name the engine
with `--dialect`. Without it, a schema counts as ClickHouse when a table has an
engine that ClickHouse alone has, such as `TinyLog` or `MergeTree`, or when it has
no table. `Memory`, `Merge` and `S3` are engines of MySQL or MariaDB too. When
they are the only hint, Ptah reads a call only where a query names a table, after
`FROM`, `JOIN` or `IN`, and MySQL has no function of these names there.

Ptah does not search the rest of the schema: a password in a comment, a default
value, a routine body or a declared row is published as written.

The managed-data layer carries each declared row set under
`application/vnd.stokaro.ptah.managed-data.v1+json`, with the version in the
media type. Every value is the YAML tag it resolved to plus the exact text that
declared it, because resolving to a Go value loses what a reference table is
made of: `007` becomes 7, `1.0` becomes 1, and `2020-01-01` becomes a timestamp.
A column absent from a row was not declared; a column written as `null` was
declared null, and nothing collapses the two.

`--checks` publishes a third layer, under
`application/vnd.stokaro.ptah.checks.v1+sql`, carrying the `-- +ptah check`
release assertions that say what the change was for. `ptah db verify --checks
oci://...` reads them back, so the assertions a reviewer approved and the
assertions that run are one set of bytes rather than two files that drifted:

```bash
ptah db verify \
  --db-url "$DATABASE_URL" \
  --checks oci://ghcr.io/acme/app-schema@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

Pin the reference by digest to make that binding hold: a tag can be moved, and a
digest names the bytes it named. An empty checks file is refused at publish
time, and an artifact that publishes no checks layer is refused at verify time,
because an operator who named an artifact expected its assertions and "this
publishes none" is a different answer from "every one held".

A reader that does not know the managed-data media type refuses the whole
artifact rather than reading the schema and deploying a database without the
rows its author declared. A `data` block with no rows in the layer, and rows in
the layer that no `data` block declares, are both refused for the same reason.

Pulling validates the artifact type, every layer media type, the expected
layout, and HCL syntax before creating the output:

```bash
ptah schema pull \
  oci://ghcr.io/acme/app-schema:stable \
  --output ./schema.hcl
```

The output file must not already exist. An artifact that declares reference rows
is written as two files: the canonical HCL at `--output`, and `managed-data.json`
beside it, which is where the rows are. Both paths are printed, and
`--schema-file` reads the pair whether it is given the HCL or the directory
holding it.

Release checks published with `--checks` are not written. The directory is
itself a schema source, and a `checks.sql` in it would make that source
ambiguous. The receipt says that the artifact carries checks and prints the
`ptah db verify --checks` argument that runs them, and `--format json` names
`checks.sql` under `unwritten`. Both hold with `--skip-parse`.

`--skip-parse` leaves out the HCL syntax check and the comparison of the row layer
with the `data` blocks, for a step that holds registry credentials and must not
report what an artifact says. The artifact type, format annotation, layer media
types, sizes, digests and file names are still checked, so a layer media type
this build does not know is still refused by the pull. Standard output adds a
line saying the schema was not parsed, `--format json` adds `"unparsed": true`, and a
Git reference refuses the flag, because a Git pull parses nothing.

`--output` has to end in `.hcl`, because the extension selects the parser that reads
the file next. `managed-data.json` is always written beside it, holding
`{"sets":[]}` when the artifact carries no rows, and a directory that already
holds one refuses the pull. That file keeps a published `data` block from opening
a file on the consumer's machine: without it, the reader takes the schema for a
working copy and follows the block's `file`. With it, the next command refuses
what a default pull refuses by reading the content, in the same words. The one
exception is a row layer beside a schema with no `data` block, which no
declaration asks for and the reader ignores.

Use the OCI schema directly for live comparison or drift detection through the
repeatable `--schema-file` input:

```bash
SCHEMA=oci://ghcr.io/acme/app-schema@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

ptah schema compare \
  --db-url "$DATABASE_URL" \
  --schema-file "$SCHEMA"

ptah schema drift \
  --db-url "$DATABASE_URL" \
  --schema-file "$SCHEMA" \
  --format json
```

OCI schema inputs can participate in the same composite desired-schema loading
path as repeatable local `--schema-file` and `--root-dir` inputs.

## Atlas-To-OCI Concept Mapping

| Atlas Registry concept | Ptah OCI equivalent |
| --- | --- |
| `atlas://app` | `oci://registry.example/team/app` |
| Unpinned source resolves to latest | An unqualified `oci://` reference resolves to `:latest` |
| Atlas login and `ATLAS_TOKEN` | `ptah oci login`, `PTAH_OCI_USERNAME`/`PTAH_OCI_PASSWORD`/`PTAH_OCI_TOKEN`, and — still — `docker login`, `DOCKER_CONFIG` and Docker credential helpers |
| Registry version | Generated `vYYYYMMDDhhmmss-<random-base32>` tag or explicit `--version` |
| Movable tag | Reference tag or repeatable `--tag` |
| Immutable version/content pin | OCI manifest `@sha256:...` digest |
| Migration directory plus `atlas.sum` | Per-file OCI layers, including `atlas.sum` or `ptah.sum` |
| Desired schema in Atlas Registry | Canonical, lossless `schema.hcl` OCI artifact |
| Deployment audit record | Best-effort deployment-report referrer after native `migrations up` |
| Stored lint results or migration plans | `migrations lint --attach` and `migrations plan --attach`; list direct descriptor metadata with `ptah oci referrers` |
| Atlas Cloud UI, promotion, policy, and account model | Not provided; use registry-native access control and tooling |

`ptah-compat migrate push` and `ptah-compat schema push` publish artifacts
to an OCI registry. Set [`PTAH_ATLAS_REGISTRY`](site/src/content/docs/atlas/project-config.md#the-repo-block-names-the-storage)
to the namespace that holds them. `ptah-compat migrate apply` keeps the
Atlas command flags.

## GitHub Actions And GHCR

The job needs `packages: write`. Docker login writes credentials that Ptah reads
through the Docker credential store:

```yaml
name: Publish migrations

on:
  push:
    branches: [main]

permissions:
  contents: read
  packages: write

jobs:
  publish:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7

      - uses: actions/setup-go@v6
        with:
          go-version: "1.26.x"

      - name: Install Ptah
        run: go install ptah.run/cmd/ptah@latest

      # No login step and no Docker: the credential is read from the
      # environment, where it appears in neither shell history nor the process
      # list. `docker/login-action` still works if the job needs Docker anyway.
      - name: Publish migration artifact
        shell: bash
        env:
          PTAH_OCI_REGISTRY: ghcr.io
          PTAH_OCI_USERNAME: ${{ github.actor }}
          PTAH_OCI_PASSWORD: ${{ secrets.GITHUB_TOKEN }}
        run: |
          ref="oci://ghcr.io/${GITHUB_REPOSITORY,,}-migrations"
          ptah migrations push "$ref" \
            --migrations-dir ./migrations \
            --verify-sum \
            --tag "$GITHUB_SHA"
```

Replace `@latest` with a release tag or commit in production CI so the Ptah
binary itself is pinned. If the GHCR package already exists under an
organization, grant the repository's Actions workflow write access in the
package settings.

For GitHub's current token and package permission model, see
[Publishing and installing a package with GitHub
Actions](https://docs.github.com/en/packages/managing-github-packages-using-github-actions-workflows/publishing-and-installing-a-package-with-github-actions).

## Related Documentation

- [Native CLI command reference](./site/src/content/docs/reference/native-commands.md)
- [Dialect and cross-cutting capabilities](./capabilities.md)
- [CLI exit codes](./exit_codes.md)
- [Issue #664](https://github.com/stokaro/ptah/issues/664)
