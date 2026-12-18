---
title: Migrate through the application's pool
description: Run Ptah migrations from Go on the database/sql pool an application or its ORM already opened.
type: how-to
audience:
  - "go-developer"
readerQuestion: "How do I run Ptah migrations on the connection pool my application already holds?"
goal: "Run embedded migrations through an existing database/sql pool, such as GORM's."
sourceOfTruth:
  - "dbschema"
  - "migration/migrator"
generated: false
overlaps: []
disposition: keep
---

An application that already holds a `*sql.DB`, such as the pool behind its ORM,
can run its Ptah migrations on that pool instead of opening a second one from a
URL. `dbschema.ConnectWithPool` takes the pool and the dialect, and the
migrator works on the connection it returns as it does on one Ptah opens: the
migration lock, the transaction mode and the revision table are the same.

## Connect through the pool

With GORM, `db.DB()` returns the pool. Pass it to `dbschema.ConnectWithPool`
with the dialect's name, and give the connection to the migrator:

```go
db, err := gorm.Open(postgres.Open(os.Getenv("DATABASE_URL")), &gorm.Config{})
if err != nil {
	return err
}
pool, err := db.DB()
if err != nil {
	return err
}

conn, err := dbschema.ConnectWithPool(ctx, pool, "postgres")
if err != nil {
	return err
}
defer dbschema.CloseAndWarn(conn) // leaves the pool open

m, err := migrator.NewFSMigrator(conn, migrations)
if err != nil {
	return err
}
return m.MigrateUp(ctx)
```

`migrations` is an `fs.FS`, such as an `embed.FS` narrowed with `fs.Sub` to the
directory that holds the files.

## What the pool must provide

Ptah checks the pool against what a migration needs, and refuses one that falls
short before anything runs on it:

- **The driver Ptah reads the engine with.** That is pgx (registered as `pgx`)
  for PostgreSQL, CockroachDB and YugabyteDB, go-sql-driver/mysql for MySQL
  and MariaDB, go-mssqldb for SQL Server, clickhouse-go for ClickHouse, go-ora
  for Oracle, and modernc's driver or the libsql driver for SQLite. Ptah's
  readers and writers classify that driver's errors, so a pool of another
  driver is refused. GORM's PostgreSQL and MySQL drivers use pgx and
  go-sql-driver/mysql. Its SQLite driver uses mattn/go-sqlite3: open the pool
  with `sql.Open("sqlite", path)` and hand it to GORM with
  `sqlite.Dialector{Conn: pool}`.
- **A selected database.** Ptah reads from the session what a URL would name:
  the schema PostgreSQL's `search_path` resolves to, and on MySQL and MariaDB
  the selected database. A MySQL-family pool that selects none is refused.
- **Enough connections at once.** A migration up under the migration lock holds
  three: the lock's session, the session the migrations run on, and one for the
  revision history. A migration down holds two. A run that needs more than the
  pool's `SetMaxOpenConns` limit is refused before it starts, rather than
  waiting for a connection none of its sessions releases. SQLite runs its
  migrations on the pool's own sessions and needs one.

## What stays the application's

Ptah borrows the pool. Closing the connection leaves the pool open, and Ptah
changes none of its settings. The session the migrations run on is discarded
when the run ends, so a setting a migration changes, such as `search_path`,
does not reach the application's next query. An in-memory SQLite database
lives in its one connection, so there the session is returned to the pool
instead.

Run the migrations before the application takes traffic, or give the pool room
for both: a run waits for a free connection like any other caller of the pool.

## Runnable example

[`examples/gorm-shared-pool`](https://github.com/stokaro/ptah/tree/master/examples/gorm-shared-pool)
migrates a PostgreSQL database through GORM's pool twice, finds nothing pending
the second time, and then counts the migrated rows through GORM. For the
migrator's other options, see [Reusable components](../components/#embed-the-migrator).
