# ADR 0097: A relative address resolves against the host's working directory

Status: Proposed

Contract: 25.30, 26.7

Deciders: Ptah maintainers

Issue: [stokaro/ptah#4204](https://github.com/stokaro/ptah/issues/4204),
[stokaro/ptah#5713](https://github.com/stokaro/ptah/issues/5713)

Relates to: [ADR 0021](0021-provider-recognition-does-not-authorize-execution.md)

## Context

An engine that runs inside the provider's process, such as DuckDB, opens a
database file the address names. A user writes a relative address,
`duckdb://./app.db`, and means the file next to where they ran `ptah`, as the
host's built-in SQLite engine reads `sqlite://./app.db`.

The host does not parse a provider's address and cannot tell a file path from
any other part of it, so the provider resolves the relative path. The
invariant this record keeps: changing how a provider is started must not
change the database the user selected.

One directory can serve two jobs:

1. The provider process's working directory, where the provider reads its own
   configuration and other relative files.
2. The base of a relative address the user gave the host.

A provider that keeps its configuration, bundled resources or a cache next to
its installation, or whose libraries read relative paths and cannot be told
otherwise, needs the first to be its own directory. The second has to stay
the host's.

## Decision

### By default the provider starts in the host's working directory

The host starts a provider in its own working directory, the one it resolves
its own relative paths against. `runtime.Start`, and the bootstrap the
conformance suite shares with it, set the directory explicitly rather than
rely on inheritance. A provider that receives no address base directory
resolves a relative file path in an address against its working directory,
which is then the host's. A provider must not change its working directory
while it serves.

### A negotiated address base separates the two directories

Contract 26.7 adds the two-way feature `database.address-base-directory` and
the field `address_base_directory` on every request that carries an address
the provider interprets: `OpenRequest`, `DatabaseContextRequest` and
`ProvisionDevRequest`.

- The value is the absolute directory the host resolves its own relative
  paths against. The host fixes it once, when it starts the provider, and
  sends the same value on every request, so resolving an address during
  planning and opening it later select the same database. The SDK client
  refuses a request that names another base. An embedder of the SDK names the
  value in `runtime.Options.AddressBaseDirectory`; empty is the host's working
  directory when `Start` runs. Without a working directory of its own, a
  provider started with an explicit base starts in it, so a provider that does
  not list the feature resolves a relative address against it too.
- The value is a clean absolute path of valid UTF-8 without control
  characters. A host working directory that is not one is not sent: the
  provider then runs in it and resolves against it without a base, and a
  provider that is to start elsewhere is refused.
- A provider that lists the feature resolves a relative file path in an
  address against the field, never against its working directory. It still
  parses its own address: the host never does.
- The base applies only to an address the host passes. A relative path in the
  provider's own configuration is the provider's to define.
- An address the provider returns, such as a provisioned dev database's, is
  absolute or resolved against the same base.

The working directory belongs to the process, so the provider lists the
feature and no engine does.

### A relative path is joined to the base, not cleaned

Under the feature the provider, not the operating system, combines the base
and a relative path, and the result must name the file the operating system
would open for that path in a process whose working directory is the base.
The base may pass through a symbolic link: under `/w/link`, which links to
`/w/real/project`, the operating system opens `/w/real/app.db` for
`../app.db`, and the cleaned join `/w/app.db` is another file. So
`provider.AddressPath` joins without cleaning, and a provider opens its result
as it is. On Windows a path rooted without a volume takes the volume of the
base, and a path relative to the current directory of the base's drive
resolves against the base.

A host may start a provider in a working directory of its own only under the
feature. A new field alone is not enough: a provider of an earlier contract
ignores an unknown field and resolves against its process directory, which
would then be the wrong one.

| Situation | Behavior |
| --- | --- |
| No working directory and no explicit base | The provider starts in the host's working directory |
| An explicit base and no working directory | The provider starts in the base |
| A working directory, and the provider lists the feature | The provider starts there and resolves addresses against the base |
| A working directory, and the provider does not list it | Refused after `Describe`, before any address reaches the provider |
| A provider that lists the feature, and a host that sends no base | The provider resolves against its working directory: the explicit base, or the host's |

## Alternatives considered

**Relative paths follow the provider's directory.** Documenting that
`./app.db` means a file in the provider's working directory is the simplest
rule, and it opens the wrong file without an error. That is the failure this
record exists to prevent.

**Pass the host's directory in a reserved environment variable**, the way the
bootstrap passes the parent's process ID. A request field states "interpret
this address relative to this directory" on the operation itself, is easy to
test, and lets each request carry its own base if one provider process ever
serves more than one project.

**Carry the directory without negotiation.** Every provider would have to
resolve against the field, and an earlier one would ignore it. Negotiation
answers both: only a provider that lists the feature receives the field, and
only such a provider may start elsewhere. Even under the feature, resolving
against a field moves work from the operating system to the provider, which
must join the path the way the operating system resolves it; the SDK's
`provider.AddressPath` carries that rule so each provider does not restate it.
A host could also send a directory other than its own; the rule above defines
the value as the directory the host resolves its own paths against, fixed for
the command.

**Resolve relative paths on the host.** The host does not parse a provider's
address. An engine could declare which part of its address is a file path,
but every engine would then have to describe its address grammar.

**Refuse a relative address.** It is a common spelling for a file database,
and the community binary accepts it for SQLite.

**Keep one directory for both jobs.** It holds the invariant without a field.
A provider that keeps its configuration next to its executable can locate it
from its executable path, or take it from the environment or the arguments its
host starts it with, and that stays the simpler choice. The address base is
for a provider whose own code or libraries read relative paths.

## Consequences

- A relative file address names the same file for the host and for a
  provider that resolves it with `provider.AddressPath`, wherever the
  provider runs.
- A provider that does not list the feature starts in the host's working
  directory or in the explicit base, and a host refuses to start it in a
  working directory of its own.
- Ptah lists the feature and sends the working directory it was run in. A
  provider manifest entry names a working directory of its own with
  `working_directory`, which must be absolute and must exist when the provider
  starts.
- A host that embeds the SDK in a long-running process resolves a relative
  address against the directory it named, or against its working directory
  when `Start` ran.
- A host written without this SDK starts a provider in its own working
  directory unless it names another, and then refuses a provider whose
  `Describe` does not list the feature.

## Acceptance evidence

- `TestProviderStartsInTheHostsWorkingDirectory`,
  `TestProviderStartsInAWorkingDirectoryOfItsOwn`,
  `TestProviderStartsInAnExplicitAddressBaseDirectory`,
  `TestProviderWithoutAnAddressBaseResolvesAgainstItsDirectory`,
  `TestProviderWithoutTheFeatureIsRefusedAWorkingDirectory` and
  `TestProviderResolvesAClimbThroughASymbolicLink` in
  `provider-sdk/integration`.
- `TestClientSendsTheAddressBase_HappyPath`,
  `TestClientSendsTheAddressBase_FailurePath`,
  `TestClientRefusesAnotherAddressBase` and
  `TestAddressBaseOfAnUnsendableHostDirectory` in `provider-sdk/runtime`.
- `TestAddressPath_HappyPath` and, on Windows,
  `TestAddressPath_WindowsVolumes` in `provider-sdk/provider`.
- `TestProviderManifestStartsTheProviderInItsWorkingDirectory`,
  `TestProviderResolvesAndOpensOneDatabaseFromItsWorkingDirectory`,
  `TestProviderManifestWorkingDirectoryRequiresTheAddressBaseFeature` and
  `TestProviderManifestRefusesAMissingWorkingDirectory` in
  `integration/providercli`, through `ptah` and the host.
