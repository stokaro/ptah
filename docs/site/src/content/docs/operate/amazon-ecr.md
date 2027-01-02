---
title: Store artifacts in Amazon ECR
description: Push and read Ptah artifacts in a private Amazon ECR repository with the AWS credentials of the environment.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I use a private Amazon ECR repository from Ptah without a docker login?"
goal: "Push a migration directory to ECR and apply it with an AWS identity."
sourceOfTruth:
  - "internal/ecrref"
  - "internal/cloudtoken"
  - "internal/ociartifact"
  - "internal/atlasregistry"
generated: false
searchAliases:
  - "ECR"
  - "AWS container registry"
overlaps:
  - /operate/oci-registry/
disposition: keep
sourceMode: command-specific
---

An `ecr://` reference names a repository in a private Amazon ECR registry. Ptah
signs in to it with the AWS credentials of the environment, so a job needs no
`docker login` and no stored registry password. Every command that accepts an
`oci://` reference accepts this one.

```text
ecr://<account>.dkr.ecr.<region>.amazonaws.com/<repository>[:tag][@digest]
```

The host ends in the domain of its AWS partition, which is `amazonaws.com.cn` in China
and `amazonaws.eu` in the European Sovereign Cloud. The domains of the isolated
partitions are accepted too.

## Push and apply

Create the repository first. ECR does not create one on a push unless the
registry has a repository creation template for it.

```bash
MIGRATIONS=ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/acme/app-migrations:v1

ptah migrations push "$MIGRATIONS" --migrations-dir ./migrations
ptah migrations up --db-url "$DATABASE_URL" --migrations-dir "$MIGRATIONS"
```

The artifact is the one an `oci://` reference with the same host and path names,
with the same digest. The scheme only says how to sign in: an `oci://` reference
to ECR uses [a registry login](../oci-registry/#authenticate-securely).

## Give the job an identity

Ptah uses the default credential chain of the AWS SDK: the `AWS_*` variables, the
shared configuration with `AWS_PROFILE`, web identity, and the role of the
container or the instance. It asks the ECR API in the region of the host name for
a token. The identity needs `ecr:GetAuthorizationToken` and the ECR pull actions,
and the push actions to publish.

To read a registry as another role, name the role in the reference:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/acme/app-migrations:v1?role_arn=arn:aws:iam::123456789012:role/migrations-reader"
```

`role_arn` is the only parameter. Ptah refuses a user name or a password in the
reference.

A VPC endpoint is set with the variables of the AWS SDK:
`AWS_ENDPOINT_URL_ECR`, and `AWS_ENDPOINT_URL_STS` for a role.

`--plain-http` does not apply to an `ecr://` reference. ECR serves HTTPS only, and
the login would travel in the clear.

## Use it from `atlas.hcl`

A `repo` block takes an `ecr://` URL as the root of its repositories:

```hcl
env "prod" {
  url = getenv("DATABASE_URL")
  migration {
    dir = "atlas://app-migrations?tag=v1"
    repo {
      url = "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/acme"
    }
  }
}
```

Ptah appends the name in the `atlas://` reference to the URL, as it does for
every storage root. This block reads `acme/app-migrations`, so that is the
repository to create. `role_arn` is written in the URL here too.
[The repo block names the storage](../../atlas/project-config/#the-repo-block-names-the-storage)
describes the block and its backups.
