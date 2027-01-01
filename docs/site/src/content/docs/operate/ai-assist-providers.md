---
title: Configure a Ptah Assist provider
description: Define, secure, and test an OpenAI-compatible or Anthropic model profile for Ptah Assist.
type: how-to
audience:
  - "application-developer"
  - "platform-engineer"
readerQuestion: "How do I connect Ptah Assist to my model endpoint?"
goal: "Configure a provider profile without storing a credential in the profile, then verify tool calling."
sourceOfTruth:
  - "internal/assistconfig"
  - "internal/aiprovider"
generated: false
searchAliases:
  - Ollama Ptah
  - OpenAI-compatible Ptah
  - Anthropic Ptah
overlaps:
  - "/operate/ai-assist/"
disposition: keep
owns:
  - cli-ptah-assist-provider-list
  - cli-ptah-assist-provider-test
---

Ptah Assist supports the OpenAI-compatible Chat Completions protocol and the
Anthropic Messages API. Provider profiles belong to the operator, never to the
repository being analyzed.

## Start from environment variables

Ptah derives profiles from common variables:

| Variables | Derived profile |
| --- | --- |
| `OPENAI_API_KEY` and optional `OPENAI_BASE_URL` | `openai` |
| `ANTHROPIC_API_KEY` and optional `ANTHROPIC_BASE_URL` | `anthropic` |
| `OLLAMA_HOST` | `ollama` |

The variables do not provide a model. Name one explicitly:

```bash
export OPENAI_API_KEY=…
export PTAH_ASSIST_MODEL=gpt-4o-mini
ptah assist provider test
```

`--provider-profile` takes precedence over `PTAH_ASSIST_PROFILE`. Both override
`default` in the file. An unknown profile name stops the command. `provider list` reports where each profile
came from but does not resolve or print credentials.

An exported empty key is a configuration error rather than an absent profile.
An empty optional base URL or `OLLAMA_HOST` is treated as absent.

## Write a profile

Profiles live in `~/.ptah/assist.yaml`. Set `PTAH_ASSIST_CONFIG` to use another
file in a container or CI job. The home file is optional. If the file named by
`PTAH_ASSIST_CONFIG` is missing, Ptah stops before selecting a provider.

```yaml
default: local

profiles:
  local:
    type: openai-compatible
    base_url: http://127.0.0.1:11434/v1
    model: a-local-model

  work:
    type: anthropic
    model: a-hosted-model
    credential: env:ANTHROPIC_API_KEY

  gateway:
    type: openai-compatible
    base_url: https://ai-gateway.example.com/v1
    model: an-approved-model
    credential: file:/run/secrets/ai-gateway
    headers:
      X-Team: platform
```

For `openai-compatible`, Ptah appends `/chat/completions` and `/models` to
`base_url`, so the value normally ends at `/v1`. A scheme and host are required.
`OLLAMA_HOST` is the sole exception that accepts a bare host, matching Ollama's
own convention. A host without a port means Ollama's port, 11434. A value with a
scheme and no port keeps the default port of that scheme.

Anthropic profiles may omit `base_url` to use the public API. `headers` and
`query` support organization gateways and Azure-style endpoints. Every profile
also accepts these limits:

| Key | Meaning |
| --- | --- |
| `timeout_seconds` | How long one request may take, from sending it to the end of the answer. The default is 300, and `0` also selects it. A negative value is refused. |
| `max_retries` | How many times a failed request is sent again. The default is 2. `0` turns retries off. |

Named gateways are protocol examples, not a tested support matrix. The endpoint
must support tool calling, and the provider test measures that behavior.

## Keep credentials out of the profile

`credential` accepts a reference, never a literal secret:

```text
env:OPENAI_API_KEY
file:/run/secrets/openai
```

Ptah resolves the reference into process memory and never writes the value.
Credential commands are unsupported because they would be arbitrary code
execution driven by configuration. A key written into `credential` is refused,
and the error does not repeat it.

On Unix, the configuration and `file:` credential must not be readable by group
or others; use mode `0600` or `0400`. Windows permission bits do not represent ACL
access, so Ptah cannot enforce the same check there.

A secret mounted into a container is refused with its default mode, and `chmod`
does not work on a read-only mount. Set the mode where the secret is mounted:

- Docker service secret: `mode: 0400`, with `uid` set to the user that runs Ptah.
- Kubernetes secret volume: `defaultMode: 0400`, in a pod whose user owns the file.
  `fsGroup` adds group access, which Ptah refuses.

Use an `env:` reference where you cannot change the mount.

A variable and a file give the same credential for the same bytes. White space
around the value is trimmed, such as the newline at the end of a file. A value
with a line break inside it cannot be sent and is refused before any request.

The `headers` map is sent verbatim and is not inspected for inline secrets. If a
gateway requires an authorization header, protect the configuration as a secret.
In an `openai-compatible` profile, two header names decide where the credential
goes, in any letter case:

- `Authorization` replaces the bearer credential. Ptah sends the value you wrote.
- `api-key` selects the Azure form. Ptah sends the credential in this header in
  place of the value you wrote, so leave the value empty.

## Keep requests at the configured endpoint

Ptah follows a redirect only within the scheme, host and port of `base_url`. It
refuses a redirect to any other address and names that address in the error. The
credential, the configured headers and the conversation are not sent there. If
the endpoint has moved, set `base_url` to its new address.

## Verify the endpoint

```bash
ptah assist provider test --provider-profile work
ptah assist provider test --provider-profile work --format json
```

The probe sends a fixed prompt with no project content and measures:

| Check | Meaning |
| --- | --- |
| reachable | The endpoint accepted a connection and did not time out. |
| credential | No authentication refusal was returned. |
| model listed | The endpoint's model list contains the configured identifier. |
| tool calling | The model returned the requested tool call. |

Anthropic exposes no model-list endpoint, so that row is reported as unavailable
and explained. Model listing is informative; tool calling is required.

The check uses the same output limits as a conversation. A provider cutoff
appears in the notes. Ptah reports a stream that ends without a completion
signal as an error, even if the provider sent some text.

Exit `0` means the profile is usable, `1` means the profile resolved but a check
failed, and `2` means configuration or credential resolution failed before a
report could be produced.

## Diagnose a provider failure

| Classification | Check |
| --- | --- |
| `auth` | Credential value or reference. |
| `unknown_model` | Model identifier and base URL. |
| `rate_limited` | Ptah reports waits on standard error and honors `Retry-After` up to one minute. A longer delay stops the request. |
| `too_large` | Request and tool-result size, or a conversation longer than the model's context window. |
| `timeout` | `timeout_seconds`, which covers the whole answer. Raise it for a slow model or a long answer. |
| `unavailable` | The provider's status. The endpoint answered and could not serve the request, for example because it is overloaded. |
| `unreachable` | Endpoint URL and server availability. |
| `provider_error` | The provider's message, then the base URL: no scheme, or a redirect to another address. |
| `malformed_response` | Whether the endpoint actually serves the declared protocol. An answer over 16 MiB also has this class. |

An error that arrives inside a stream has the class of the matching HTTP status.
A request you interrupt has no class: Ptah reports that it was canceled and does
not send it again.

Ptah preserves the provider's message. When the message quotes the credential, or
a configured header or query parameter that holds one, Ptah prints `[redacted]`
in its place. It retries only failures that produced no answer; it never repeats a partial model
answer already shown to the user.
