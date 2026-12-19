# TenIO Open World

Durable world checkpoints, cross-process player handoff, and dynamic zone placement for Java 21.

TenIO Open World is an optional JDBC coordination module. [TenIO Core](https://github.com/congcoi123/tenio-core#readme)
owns connections, sessions, and commands. [TenIO Engine](https://github.com/congcoi123/tenio-engine#readme)
owns active simulation and replication. This module owns the durable state and routing records
that game processes share. It has no production dependencies beyond Java 21 and uses an
application-supplied JDBC `DataSource`.

## Managed layouts

Use the WorldStore constructor with an expected layout ID for managed worlds.
Apply the bundled schema before startup and call verifyLayout with the initial
layout ID. The schema includes active_layout on tenio_world and released_at on
tenio_world_zone. Keep Java and SQL revisions together.

Preview repartition with apply set to false. Drain active leases before committing
a change. Destination selection must return a zone in the target layout for every
live entity. Restart workers with the committed layout. Stale workers are fenced.
Use applyApprovedRepartition when approval and receipt storage must share the
world transaction. See WorldStoreTest for H2 examples.

## Module features

| Area | Support | Application responsibility |
| --- | --- | --- |
| Persistent world state | Versioned entity snapshots, bounded restore pages, and tombstones | Encode complete state and choose when to checkpoint |
| Cross-zone player transfer | Atomic durable owner change, idempotent receipts, and a recoverable destination arrival queue | Freeze source input, admit the arrival, and switch the player session |
| Dynamic zone allocation | Worker heartbeats, capacity-based placement, readiness, lease renewal, and reassignment with fencing epochs | Start workers and request placement for zones when needed |

## Test locally with H2

From the module root, run the default suite with a Java 21 JDK and Maven.

```sh
mvn clean test checkstyle:check
```

Maven supplies H2 as a test dependency. The tests use embedded in-memory and file-backed
databases in PostgreSQL compatibility mode. They require no database server, credentials,
or environment variables. They cover checkpoint recovery, zone allocation, and transfer between
two store instances. Start here before running the [PostgreSQL checks](#postgresql-verification).

## Guides and examples

- [Core and Engine integration](./docs/integration.md) covers the worker lifecycle, checkpoint
  sequencing, and cross-zone handoff, including recovery after a lost response.
- [Embedded H2 tests](./src/test/java/com/tenio/openworld/WorldStoreTest.java) show how to open a
  local H2 data source and exercise the full checkpoint and handoff flow.
- [PostgreSQL handoff test](./src/test/java/com/tenio/openworld/PostgresHandoffTest.java)
  runs destination import in a separate JVM.
- [PostgreSQL benchmark](./src/test/java/com/tenio/openworld/PostgresPerformanceTest.java)
  measures checkpoint and handoff latency with one and four concurrent clients.
- [Validation and operating limits](./docs/validation.md) lists the covered cases and the remaining
  deployment work, including [measured latencies](./docs/validation.md#benchmark-results).

## PostgreSQL verification

Enable the `postgresql-integration` profile to add the PostgreSQL driver and include the
cross-JVM test alongside the H2 suite. Use a disposable PostgreSQL database.

```sh
TENIO_TEST_POSTGRES_URL=jdbc:postgresql://localhost:5432/tenio_test \
TENIO_TEST_POSTGRES_USER=tenio_test \
TENIO_TEST_POSTGRES_PASSWORD=your_test_password \
mvn -Ppostgresql-integration clean test checkstyle:check
```

On Windows PowerShell, set the same variables through `$env:TENIO_TEST_POSTGRES_URL`,
`$env:TENIO_TEST_POSTGRES_USER`, and `$env:TENIO_TEST_POSTGRES_PASSWORD` before running Maven.

With the same PostgreSQL settings, enable the timing test with
`TENIO_TEST_POSTGRES_BENCHMARK=true` or `$env:TENIO_TEST_POSTGRES_BENCHMARK = "true"`
on Windows. Run the entire suite as above or run the benchmark on its own.

```sh
mvn -Ppostgresql-integration -Dtest=PostgresPerformanceTest test
```

## Quick start

Pass the same world ID and payload limit to each process. Run schema initialization from a single
deployment process, or apply the SQL and call `initializeWorld` with an account that can seed
the world row.

```java
var world = new WorldStore(dataSource, "my-world", 64 * 1024);
world.initialize();

var leaseDuration = Duration.ofSeconds(30);
world.heartbeat("worker-a", 4, leaseDuration);
var assignment = world.allocate("town", leaseDuration).orElseThrow();
long cursor = 0;
while (true) {
    var checkpoints = world.restore(assignment, cursor, 100);
    if (checkpoints.isEmpty()) {
        break;
    }
    for (var checkpoint : checkpoints) {
        restoreInGame(checkpoint);
    }
    cursor = checkpoints.getLast().entityId();
}
// Reconcile pending arrivals before publishing the route.
world.setReady(assignment, true);

// Revision zero creates a new entity with an unused ID.
long revision = world.checkpoint(assignment, 42, 0, encodedCharacter);
```

`worker-a` is suitable for a local example. Give each deployed process a unique ID for its
lifetime. Allocation is idempotent while a zone retains a live assignment. A worker polls
`assignments`, restores pages, and calls `setReady` before Core routes sessions there.

## Requirements

Java 21 or newer. Use Maven to build from source. The application supplies a JDBC `DataSource`
and a driver for its database. The library uses JDBC from the JDK.

| Dependency | Used for |
| --- | --- |
| H2 | Default embedded tests |
| JUnit Jupiter | Test suite |
| PostgreSQL JDBC driver | Opt-in integration tests and benchmarks |

## License

TenIO Open World is available under the [MIT License](./LICENSE).

## Changelog

See the [changelog](./CHANGELOG.md) for the full release history.

## Contributing

Run the [default H2 tests and Checkstyle](#test-locally-with-h2) before submitting a change.
Enable [PostgreSQL verification](#postgresql-verification) for changes to cross-process
handoff or shared database behavior.

## Installation

Add the dependency to your Maven project.

```xml
<dependency>
    <groupId>io.github.congcoi123</groupId>
    <artifactId>tenio-open-world</artifactId>
    <version>0.1.0</version>
</dependency>
```

To build from source and install the artifact into your local Maven repository, run this command
from the module root.

```sh
mvn clean install
```

The build produces the library, sources, and Javadoc JARs in `target/`. The library JAR
includes the JDBC schema. Checkstyle, the embedded H2 tests, and the 80% line-coverage check
run as part of the build.

GPG signing remains enabled during `verify`, so both `install` and `deploy` require GPG and
an available signing key. To verify the build locally without signing, skip only that step
for the current command.

```sh
mvn -Dgpg.skip=true clean install
```

For a Maven Central release, configure the `central` server in Maven `settings.xml` with
a Central Portal token and make your GPG signing key available. Run from the module root.

```sh
mvn clean deploy
```

Review the validated deployment in the Central Portal before publishing it.

For multiple game processes, point each process at the same PostgreSQL database using your
application's JDBC driver and connection pool. Set connection, statement, and lock timeouts
appropriate to your lease intervals. The [schema](./src/main/resources/open-world-schema.sql)
is shared by the H2 tests and PostgreSQL deployments.

> Happy Coding
