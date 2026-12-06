# Integrating TenIO Core and TenIO Engine

Core remains responsible for session ownership and packet delivery. Engine's `WorldZone` is the
single writer for live game state. `WorldStore` coordinates durable state between worker processes.

## Worker lifecycle

1. Register a process-unique worker ID with `heartbeat` and choose a zone capacity. Refresh the
   worker lease before renewing its individual zone leases. The database supplies the clock.
2. The application or coordinator calls `allocate` when a zone is needed. The least-utilized live
   worker with a free slot gets the assignment. Poll `assignments` and honor the worker ID and epoch.
3. Before routing input, restore entity pages in ID order. Decode each checkpoint, retain its
   durable revision in the application, and use `WorldZone.submit` and `spawn` to install it on the
   simulation writer. Restore pages while ingress is closed. Process or reconcile pending
   arrivals before calling `setReady(lease, true)`.
4. Look up `owner(entityId)` and `route(zoneId)` during reconnect and routing recovery. Verify the
   assignment epoch at the receiving worker. Stop inbound routing and simulation writes on a
   stale lease, or if you cannot confirm renewal before your safety deadline.
5. To drain a worker, mark the route unready, stop new input, flush final snapshots, and release
   the assignment. After expiry or release, allocate it to a live worker and repeat restore.

Use an application-owned bounded I/O executor. Capture immutable snapshots on the Engine writer,
persist them asynchronously, and apply results on the writer. Retry queue admission explicitly
when `WorldZone.submit` rejects a command. Serialize checkpoint writes for a single entity and
advance its durable revision only after confirmation. A database revision is independent of an
Engine tick, observer-frame revision, or input sequence. Configure game data versioning inside
your payload. The module stores application-defined bytes and entity ownership.

## Cross-zone handoff

| Stage | Action |
| --- | --- |
| Freeze at source | Validate the portal and destination. Freeze gameplay/input for the character on the source writer. Drain pending checkpoints for that entity. Capture the full destination snapshot and the latest persisted revision. |
| Commit durable ownership | Send a `TransferRequest` with a stable UUID, source lease, destination zone, revision, and snapshot to an I/O worker. `transfer` commits the new owner, pending arrival, and receipt in one transaction. |
| Finish source removal | After a confirmed commit, keep source input frozen and run source teardown on its writer. Route the source's acknowledgment separately from the transfer request if the application needs it. |
| Import at destination | Read `arrivals` under the current destination lease. Import each arrival idempotently by request ID and entity revision using the destination writer. Confirm import with `acknowledgeArrival` on an I/O worker, then start accepting gameplay for the entity. |
| Switch session | Resolve the current destination route and switch the Core session/room or reconnect the client according to the host application. Create a fresh Engine observer stream before publishing destination state. |

Use a regular pending-arrival poll even if the application sends a direct destination
notification. Poll from cursor zero between sweeps. The store rejects checkpoint, deletion, and
another transfer of the entity while its arrival is pending. Acknowledgment only clears the
matching arrival. The latest stored snapshot stays available for restore.

If SQL or the transport fails during commit, hold the source frozen and retry the exact request
with the same UUID and payload. The receipt is returned after a successful retry even if the old
lease expires. When no receipt exists, retry requires current ownership and the original revision.
A delayed receipt describes the original commit. Resolve the current durable owner and live route
before session routing. After a confirmed rejection, resume source input only if the source
still holds a live lease and owns the same revision. After a source crash, rebuild from the durable
owner rather than reviving the former worker's in-memory entity.

Engine's `ZoneTransfer` is sufficient for same-JVM moves when the application does not need
a durable handoff. For persistent gameplay, use this module as the ownership authority. Do not
perform both transfers independently for the same entity.

## Deployment boundary

The application owns the worker-to-endpoint mapping, service identity, admission checks, Core
session reattachment, and gameplay side effects. Keep the JDBC API behind trusted server code.
The store has no network listener, background executor, process orchestrator or multi-region
consensus layer. All writes serialize on a world row for a simple correctness boundary. Keep
checkpoints and lease calls off the tick loop, and measure contention with realistic traffic.
