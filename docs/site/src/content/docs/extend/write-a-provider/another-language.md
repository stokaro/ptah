---
title: Write a provider in another language
description: Generate gRPC bindings, start an authenticated provider process, and test it through Ptah.
type: how-to
audience:
  - "integration-developer"
readerQuestion: "How do I build a Ptah provider without using the Go SDK?"
goal: "Build and test a provider executable using the protobuf contract and authenticated subprocess transport."
sourceOfTruth:
  - "provider-sdk/README.md"
  - "provider-sdk/protocol/experimental/provider.proto"
  - "provider-sdk/internal/bootstrap"
  - "provider-sdk/cmd/ptah-provider-conformance"
  - "github:stokaro/ptah-provider-examples"
generated: false
searchAliases:
  - "non-Go provider examples"
  - "gRPC provider bootstrap"
overlaps:
  - /extend/write-a-provider/architecture/
  - /extend/write-a-provider/testing/
  - /extend/executable-providers/
disposition: keep
---

Build a separate executable that speaks Ptah's gRPC contract and runs under
Ptah's authenticated subprocess transport. Start with an example in
[Python](https://github.com/stokaro/ptah-provider-examples/tree/master/python),
[C#](https://github.com/stokaro/ptah-provider-examples/tree/master/csharp),
[C++](https://github.com/stokaro/ptah-provider-examples/tree/master/cpp),
[Rust](https://github.com/stokaro/ptah-provider-examples/tree/master/rust), or
[TypeScript](https://github.com/stokaro/ptah-provider-examples/tree/master/typescript).
All examples use the same local `polyglot` engine backed by SQLite. You can
build each one, inspect a fresh database through Ptah, and apply a one-table
schema.

## 1. Generate gRPC bindings

Choose the provider SDK release compatible with the Ptah version you target.
Use that release's
[`provider.proto` (latest development source)](https://github.com/stokaro/ptah/blob/master/provider-sdk/protocol/experimental/provider.proto)
and your language's protobuf and gRPC generators. The examples vendor
`provider.proto` from SDK v0.50.0, the control protos from go-plugin v1.8.0,
and the gRPC health proto. See
[the pinned files](https://github.com/stokaro/ptah-provider-examples/tree/master/proto).

## 2. Implement the provider and lifecycle

Implement `Describe`, `Open`, and `Close`. The description names the
provider, its engines, the contract major, and its supported features.
A minimal provider exposes `Inspect`, `Render` and `Execute`. To analyze
SQL, also offer `sql.analyze` and implement `AnalyzeSQL`. If the provider
applies plans under a migration lock, implement
`TryLock`, `CheckLock`, and `ReleaseLock` and advertise `sessions.locks`.
See [How a provider works](../architecture/) for negotiation, session
lifetime, execution outcomes, and lock behavior.

Read the bootstrap cookie from `PTAH_PROVIDER_BOOTSTRAP`, the parent PID
from `PTAH_PROVIDER_PARENT_PID`, and the PEM client certificate from
`PLUGIN_CLIENT_CERT`. Use the supplied certificate to authenticate Ptah
and generate the server certificate. Serve the Provider RPCs, gRPC health,
and go-plugin's controller, broker, and standard-I/O services over the
authenticated loopback listener. Verify that the supplied PID identifies the actual
parent. Accept PID 1 when the host runs as the container entry point. Watch
the parent and exit when it dies.

For a TCP listener, write one newline-terminated handshake line and flush
it after the listener is ready. Here, `PORT` is the bound port and
`CERTIFICATE` is the standard, unpadded base64 of the DER server certificate.

```text
1|1|tcp|127.0.0.1:PORT|grpc|CERTIFICATE
```

Reserve standard output for that line. The
[bootstrap specification (latest development source)](https://github.com/stokaro/ptah/blob/master/provider-sdk/README.md#bootstrap-specification)
defines the cookie, certificates, and control services.

## 3. Package and check the executable

Build one executable for the target platform. For Python and TypeScript,
package the application with its runtime so the executable contains the
provider you intend to pin. See [Select the executable](../../executable-providers/#select-the-executable)
for manifest fields, checksum scope, and how to select the provider.

Run [the conformance suite](../testing/#test-an-executable-from-another-language)
against the executable using a disposable database. Run Ptah too. Check the
provider, inspect the empty database, apply a plan, inspect the result, and
verify that the same schema plans no changes. The example repository runs
those checks for each language against a pinned Ptah release.

## Match the bytes of a model definition

Ptah checks a JSON model definition byte for byte before accepting its
SHA-256 digest. Sort object keys by the UTF-8 bytes of each decoded key.
Remove whitespace outside strings. Keep array order and the exact spelling
of numbers, including `1.0`. Reject duplicate keys, invalid UTF-8, unpaired
surrogates, trailing values and nesting beyond 256 levels.

Write strings in UTF-8. Leave `/` unescaped. Use short escapes for backslash,
double quote, `\b`, `\f`, `\n`, `\r` and `\t`. Use four-digit `\u` escapes
with lowercase hex digits for the remaining C0 controls, `<`, `>`, `&`,
U+2028 and U+2029.

For input `{"é": 1.0, "a": "<>&\/\u2028\u2029\b\f"}`, hash these bytes
without a final newline.

```json
{"a":"\u003c\u003e\u0026/\u2028\u2029\b\f","é":1.0}
```
