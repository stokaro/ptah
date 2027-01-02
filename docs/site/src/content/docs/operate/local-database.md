---
title: Run a local database container
description: Start a named database container from a docker:// URL or an env's docker block, apply migrations to it, and remove it.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I get a local database to apply migrations to?"
goal: "Start a named database container, connect to it, and remove it."
sourceOfTruth:
  - "internal/dbcontainer"
  - "internal/cli/dbcontainer"
  - "internal/devdocker"
generated: false
searchAliases:
  - "atlas tool docker"
  - "local development database"
overlaps:
  - /concepts/database-urls-and-dev-databases/
disposition: keep
sourceMode: command-specific
owns:
  - cli-ptah-db-start
  - cli-ptah-db-stop
---

`ptah db start` starts a database container that keeps running and prints its URL.
It accepts the `docker://` URLs that `--dev-url` accepts, or the dev URL of an env.
A dev database is removed when its command ends, and this container stays until
`ptah db stop` removes it.

You need a `docker` client that reaches a container runtime.

## Start it and apply migrations

```bash
export DATABASE_URL=$(ptah db start --docker-url docker://postgres/17/app --name my-db)
ptah migrations up --db-url "$DATABASE_URL" --migrations-dir ./migrations
```

Standard output holds only the URL. `--name` is the name of the container, as
`docker ps` shows it.

Each start draws a new password. Keep the URL for as long as you use the database:
Ptah does not print it again. `docker inspect` shows the password to everybody who
reaches the daemon. Docker can choose another port when a
stopped container starts again, and the URL is then out of date.

A container is removed again when its URL cannot be written, for example into a closed
pipe.

### A container runtime on another machine

With a local container runtime the port is open on `127.0.0.1` alone. When
`DOCKER_HOST` or the docker context names another machine, that machine opens the port
on every interface, because Ptah connects to it over the network. It stays open until
`ptah db stop`, and the drawn password is what protects the database. Ptah warns about
it at the start. Use a local runtime, or a machine whose network you trust.

## Use the docker block of an env

With `--env`, the dev URL of the env is used. A
[`docker` block](../../atlas/project-config/#docker-dev-database-block) gives the
image, the container settings and the baseline:

```hcl
docker "postgres" "dev" {
  image    = "postgres:17"
  database = "app"
  baseline = <<SQL
CREATE EXTENSION pg_trgm;
SQL
}

env "local" {
  dev = docker.postgres.dev.url
}
```

```bash
ptah db start --env local --name my-db
```

The baseline runs once, before the URL is printed. An image that the block builds
stays after `ptah db stop`.

## Databases that are refused

Ptah does not clean a database here, so data cannot be lost to a wrong name:

- A container with the name exists. Use the URL that its start printed, or remove
  the container first.
- The database holds objects before the baseline runs, because the image or a
  mounted init script created them. The container is removed again. Start such an
  image with `docker run`.

After an error or an interrupt, no container is left.

## Remove it

```bash
ptah db stop --name my-db
```

This removes the container with its data. `--name` takes the whole name and not an ID. A
container that `ptah db start` did not start under that name is refused.

## In ptah-compat

`ptah-compat tool docker --url` and `tool docker kill` do the same, with the
project flags of the other verbs. The command that Atlas documents cleans a database
that is not empty, and Ptah refuses it. Strict mode does not have the command,
because the community binary does not.
