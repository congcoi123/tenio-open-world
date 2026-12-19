# CHANGELOG

## Unreleased

- Added layout verification, drained repartitioning, approval callbacks and stale layout fencing.
- Added active_layout and released_at to the schema and tests for rollback and ownership preservation.

## 0.1.0 2026-12-06 Feature release

- Added durable snapshots, optimistic revisions, paginated restore, and entity tombstones.
- Added worker heartbeats, capacity-based placement, readiness, and fenced zone leases.
- Added transactional ownership changes, idempotent transfer receipts, and recoverable arrivals.
- Added default embedded H2 tests for Java 21 and Core Checkstyle rules.
- Added a separate-JVM handoff test under the opt-in PostgreSQL profile.
- Added an opt-in PostgreSQL benchmark for concurrent checkpoints and handoffs.
