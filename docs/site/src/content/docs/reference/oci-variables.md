---
title: OCI registry variables
description: Environment variables for registry credentials, TLS, artifact provenance and referrer publication.
type: reference
audience:
  - "all-users"
readerQuestion: "Which `PTAH_OCI_*` variables does Ptah read, and what does each one do?"
goal: "Look up the `PTAH_OCI_*` variables for registry access, provenance and attached reports."
sourceOfTruth:
  - "internal/ocicredentials"
  - "internal/ociartifact"
generated: false
overlaps: []
disposition: keep
---

No flag binds these variables. Every command that opens an `oci://` reference
reads them. The [OCI registry guide](../../operate/oci-registry/) shows the
commands.

## Registry credentials

| Variable | Meaning |
| --- | --- |
| `PTAH_OCI_USERNAME` | Registry username. |
| `PTAH_OCI_PASSWORD` | Registry password, used with `PTAH_OCI_USERNAME`. |
| `PTAH_OCI_TOKEN` | Registry identity token, used on its own. |
| `PTAH_OCI_REGISTRY` | The one registry host the variables above apply to. The comparison ignores ASCII letter case. Unset, they apply to every registry. |
| `PTAH_OCI_CONFIG` | Path of Ptah's credential file. The default is `~/.ptah/registries.json`. |
| `PTAH_OCI_CREDENTIAL_STORE` | `file` keeps a credential from `ptah oci login` out of the platform keychain. An empty value selects the default, and any other value is refused. |

A username without a password, or a password without a username, stops the run.
Ptah does not continue with a stored credential, because the job would then use
another account than the one it was given.

Set `PTAH_OCI_REGISTRY` when a job talks to more than one registry, so that the
credential for one is not offered to the other. `docker.io` and
`registry-1.docker.io` both name Docker Hub.

An [`ecr://` reference](../../operate/amazon-ecr/) reads none of them. It signs in
with the AWS credential chain.

There is no password flag. A password on a command line lands in the shell
history and in the process list.

## TLS

| Variable | Meaning |
| --- | --- |
| `PTAH_OCI_CA_FILE` | PEM file of certificate authorities to trust in addition to the system roots. At most 4 MiB, with at least one certificate and nothing but certificates. |
| `PTAH_OCI_CLIENT_CERT` | Client certificate for mutual TLS. |
| `PTAH_OCI_CLIENT_KEY` | Private key of the client certificate. |

Set the client certificate and its key together. One without the other is
refused.

## Provenance

A push records where the artifact came from. `ptah oci inspect` shows the
annotations.

| Variable | Annotation | Default |
| --- | --- | --- |
| `PTAH_OCI_SOURCE` | `org.opencontainers.image.source` | The GitHub server and repository in GitHub Actions |
| `PTAH_OCI_REVISION` | `org.opencontainers.image.revision` | `GITHUB_SHA` |
| `PTAH_OCI_BUILD_RUN` | `io.stokaro.ptah.build-run` | `GITHUB_RUN_ID` |

Without a value and a default, the artifact carries no such annotation.

## Referrer publication

`PTAH_OCI_REFERRER_POLICY` decides how an attached report can be found, for every
command that attaches one: `migrations lint --attach`, `migrations plan --attach`
and the deployment report of `migrations up`.

| Value | Effect |
| --- | --- |
| `auto` (default) | Uses the registry's referrers index where it exists, and Ptah's own tag where it does not. |
| `api` | Uses the index only. Publishing to a registry without it fails. |
| `required-api` | Checks for the index first, so nothing is written to a registry without it. |
| `tag` | Writes Ptah's own tag only, for a registry whose index gives wrong answers. |

## Next steps

- [OCI registry artifacts](../../operate/oci-registry/)
- [Configuration reference](../configuration/)
