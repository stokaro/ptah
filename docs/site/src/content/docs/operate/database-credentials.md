---
title: Keep a database password out of the project file
description: Read the database URL or its password from an environment variable, a secret file, a secret manager, a cloud token or a vendor command.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I keep a database password out of ptah.yaml and atlas.hcl?"
goal: "Give Ptah a database password that no project file holds."
sourceOfTruth:
  - "config/projectconfig"
  - "internal/atlasruntimevar"
  - "integration/atlasprojectdata"
generated: false
searchAliases:
  - "secret manager"
  - "database password"
  - "Vault"
overlaps:
  - /atlas/project-config/
disposition: keep
---

A project file is committed, so it must not hold the password of a shared
database. `ptah.yaml` cannot refer to a secret: its `url` is literal text, and
`url: ${DATABASE_URL}` is read as those characters. Either leave `url` out and
export `PTAH_DB_URL`, or describe the environment in `atlas.hcl`, which can read
the value from elsewhere.

| The password is in | Use |
| --- | --- |
| An environment variable | [`PTAH_DB_URL`](#use-ptah_db_url-with-ptahyaml) or [`getenv`](#read-an-environment-variable-in-atlashcl) |
| A mounted file | [`data "runtimevar"` with `file://`](#read-a-secret-file) |
| AWS or Google Cloud | [`data "runtimevar"` with the manager's URL](#read-a-secret-manager) |
| No static password | [A cloud database token](#use-a-cloud-database-token) |
| Another secret store | [`data "external"`](#run-a-vendor-command) |

## Use PTAH_DB_URL with ptah.yaml

Leave `url` out of the environment. The other settings still come from the file:

```yaml
env:
  prod:
    migration:
      dir: migrations
```

```bash
export PTAH_DB_URL='postgres://app:p%40ss@db.example.com:5432/app?sslmode=require'
ptah migrations status --env prod
```

A password typed on a command line stays in the history of the shell. Let the
secret store of your CI set the variable, or read it with `read -rs PTAH_DB_URL`
and export it after that.

`sslmode=require` encrypts the connection and does not check who answers. Where
another host could answer, use `sslmode=verify-full` with `sslrootcert` and the
certificate authority of the server.

Escape the password for a URL: `@` is `%40`, `/` is `%2F` and `:` is `%3A`.

## Read an environment variable in atlas.hcl

```hcl
env "prod" {
  url = getenv("DATABASE_URL")
}
```

To keep only the password in the variable, build the URL with `urluserinfo`. It
escapes the user name and the password:

```hcl
env "prod" {
  url = urluserinfo("postgres://db.example.com:5432/app?sslmode=require", "app", getenv("DATABASE_PASSWORD"))
}
```

## Read a secret file

`data "runtimevar"` reads a file and accepts an absolute path, such as a mounted
Kubernetes or Docker secret. `file()` does not: it reads only below the
directory of `atlas.hcl`. The value is the exact content of the file, so remove
a final line break with `trimspace`:

```hcl
data "runtimevar" "password" {
  url = "file:///run/secrets/db-password"
}

env "prod" {
  url = urluserinfo("postgres://db.example.com:5432/app?sslmode=require", "app", trimspace(data.runtimevar.password))
}
```

## Read a secret manager

The same data source opens the URL of a secret manager. This secret holds a JSON
object with `username` and `password`:

```hcl
data "runtimevar" "db" {
  url = "awssecretsmanager://prod/app/db?region=us-east-1&decoder=string"
}

locals {
  db = jsondecode(data.runtimevar.db)
}

env "prod" {
  url = urluserinfo("postgres://db.example.com:5432/app?sslmode=require", local.db.username, local.db.password)
}
```

For another manager, change the URL:

| Manager | URL |
| --- | --- |
| AWS Secrets Manager | `awssecretsmanager://prod/app/db?region=us-east-1&decoder=string` |
| AWS Parameter Store | `awsparamstore:///prod/app/db?region=us-east-1&decoder=string` |
| Google Secret Manager | `gcpsecretmanager://projects/my-project/secrets/app-db?decoder=string` |

Ptah signs in with the credential chain of that cloud, such as `AWS_PROFILE`, a
workload identity or Google application default credentials.

## Use a cloud database token

A token replaces the static password with one that expires. Each example goes
beside an `env` block like those above:

```hcl
data "aws_rds_token" "db" {
  endpoint = "app.abc123.us-east-1.rds.amazonaws.com:5432"
  region   = "us-east-1"
  username = "app"
}

env "aws" {
  url = urluserinfo("postgres://app.abc123.us-east-1.rds.amazonaws.com:5432/app?sslmode=verify-full&sslrootcert=/etc/ssl/rds-global-bundle.pem", "app", data.aws_rds_token.db)
}
```

An RDS token is a password that works for 15 minutes, so the example checks the
server against the certificate bundle that AWS publishes for RDS.

```hcl
data "gcp_cloudsql_token" "db" {}

env "gcp" {
  url = urluserinfo("postgres://10.0.0.5:5432/app?sslmode=require", "app@my-project.iam", data.gcp_cloudsql_token.db)
}
```

```hcl
data "azure_db_token" "db" {}

env "azure" {
  url = urluserinfo("postgres://myserver.postgres.database.azure.com:5432/app?sslmode=require", "app@contoso.onmicrosoft.com", data.azure_db_token.db)
}
```

[Cloud database tokens](../../atlas/project-config/#cloud-database-tokens) has
every attribute and a Databricks example.

## Run a vendor command

`data "external"` runs a program and returns its standard output. This one reads
HashiCorp Vault with the `vault` command line:

```hcl
data "external" "db" {
  program = ["vault", "kv", "get", "-format=json", "-field=data", "secret/prod/app"]
}

locals {
  db = jsondecode(data.external.db)
}

env "prod" {
  url = urluserinfo("postgres://db.example.com:5432/app?sslmode=require", local.db.username, local.db.password)
}
```

Native `ptah` runs a program that a project file names only with
`--allow-config-exec`:

```bash
ptah migrations status --env prod --migrations-dir migrations --allow-config-exec
```

## Verify

Run a command that only reads, with the environment selected:

```bash
ptah migrations status --env prod --migrations-dir migrations
```

The `Database:` line shows the address with the password as `***`. Error
messages hide it too; see
[secrets in errors](../../concepts/database-urls-and-dev-databases/#secrets-in-errors-and-program-output).
Ptah reads a data source only when the selected environment uses it, so a
developer without access to the secret manager can still use another environment
of the same file.

## What was tested

The `PTAH_DB_URL`, `getenv`, secret file and Vault routes were run against
PostgreSQL. AWS Secrets Manager and AWS Parameter Store were run against a local
server that answers the AWS API, not against AWS. Google Secret Manager and the
cloud tokens were not run against a cloud account.

## Next steps

- Looking up a data source or a URL function? [Atlas project config](../../atlas/project-config/#runtime-variable-data-source).
- Running migrations from a pipeline? [Testing in CI](../../testing/ci/).
