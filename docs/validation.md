# Validation and operating limits

The default Maven suite runs nine tests against embedded H2 in PostgreSQL compatibility mode.
It checks file-backed persistence across database shutdown, optimistic revisions, restore paging,
tombstones, lease expiry and renewal, capacity enforcement under concurrent allocation, competing
transfers, and rollback when receipt insertion fails. It also exercises the full handoff using two
store instances and the database clock. The opt-in PostgreSQL profile verifies the shared store
across two JVMs and supports the benchmark below.

The module uses the TenIO Core Checkstyle rules with indentation and import groups adapted to
the four-space source formatting. The 100-character line limit and the remaining checks are
enforced for both main and test code. Maven treats warnings as violations. The module builds
against Java 21.

## Benchmark results

The local run used OpenJDK 21.0.13.1 on Linux x86-64 and PostgreSQL 17.12 over loopback. The
JDBC data source opened a fresh connection per operation. Clients shared a world and alternated
an entity between a dedicated pair of zones. Each client used a 1 KiB payload and warmed up
with 25 repetitions before timing 100 repetitions. A handoff measures the transfer commit,
destination poll, and acknowledgment. It excludes Engine import and client session switching.

| Operation | Concurrent clients | Samples | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Checkpoint | 1 | 100 | 6.137 ms | 7.585 ms | 12.151 ms |
| Durable handoff | 1 | 100 | 19.635 ms | 22.880 ms | 29.794 ms |
| Checkpoint | 4 | 400 | 11.361 ms | 18.383 ms | 26.694 ms |
| Durable handoff | 4 | 400 | 36.502 ms | 55.961 ms | 62.643 ms |

The benchmark checks the revision and arrival receipt on every handoff. Timing has no CI pass
threshold. These measurements include connection setup and contention on the world lock.
Use the [README instructions](../README.md#postgresql-verification) with a disposable database
to reproduce the run.

## Boundaries for production

- Each world serializes operations through one database row lock. Per-zone simulation continues
  independently. No throughput or multi-region latency guarantee has been established.
- Placement consumes live worker capacity when a zone is requested. Running-zone migration,
  autoscaling, latency-based regional selection, and worker creation are external policies.
- An entity checkpoint is atomic. The store does not capture an atomic snapshot of all entities
  in a zone, and crash recovery rolls back in-memory work after the most recent checkpoint.
- A transfer is atomic at the database. Session switching, destination simulation import, and
  reliable queuing for application side effects require the host integration. Preserve source
  quiescence through ambiguous commit outcomes.
- The application supplies database recovery, migrations, retention, and backups. Worker IDs,
  tombstones, and transfer receipts are retained. Cleanup requires a documented retry and ID
  reuse policy before any history can be pruned.
- The PostgreSQL test uses one database on the local machine. Production rollout requires
  tests against the actual pool, schema permissions, failover configuration, and game traffic.
