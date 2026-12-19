/*
The MIT License

Copyright (c) 2016-2026 kong <congcoi123@gmail.com>

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
*/

package com.tenio.openworld;

import javax.sql.DataSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;

/**
 * Transactional, JDBC-backed storage for one world. All mutations and fenced reads take the world
 * row lock. Calls are synchronous and belong on application-owned I/O threads.
 */
public final class WorldStore {

    private static final Duration MAX_LEASE = Duration.ofHours(1);
    private static final byte[] EMPTY_PAYLOAD = new byte[0];
    private static final String RETIRED_WORKER = "tenio-layout-retired";
    private static final int REPARTITION_PAGE_SIZE = 128;
    private final String expectedLayout;
    private final DataSource dataSource;
    private final String worldId;
    private final int maxPayloadBytes;
    private final DatabaseClock clock;

    /**
     * Connects to a world in a shared database.
     *
     * @param dataSource      application-owned connection provider returning fresh connections
     * @param worldId         stable world namespace
     * @param maxPayloadBytes maximum checkpoint or transfer payload accepted by this instance
     */
    public WorldStore(DataSource dataSource, String worldId, int maxPayloadBytes) {
        this(dataSource, worldId, maxPayloadBytes, WorldStore::readDatabaseMillis, null);
    }

    /**
     * Connects to a managed world and fences operations from any other layout.
     *
     * @param dataSource application-owned connection provider
     * @param worldId stable world namespace
     * @param maxPayloadBytes maximum checkpoint or transfer payload accepted
     * @param expectedLayout required active layout, or null for unmanaged worlds
     */
    public WorldStore(DataSource dataSource, String worldId, int maxPayloadBytes,
            String expectedLayout) {
        this(dataSource, worldId, maxPayloadBytes, WorldStore::readDatabaseMillis, expectedLayout);
    }

    WorldStore(DataSource dataSource, String worldId, int maxPayloadBytes, DatabaseClock clock) {
        this(dataSource, worldId, maxPayloadBytes, clock, null);
    }

    private WorldStore(DataSource dataSource, String worldId, int maxPayloadBytes,
            DatabaseClock clock, String expectedLayout) {
        this.expectedLayout = expectedLayout == null
                ? null : WorldIdentifiers.requireId(expectedLayout);
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.worldId = WorldIdentifiers.requireId(worldId);
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxPayloadBytes <= 0) {
            throw new IllegalArgumentException("Expected a positive payload limit");
        }
        this.maxPayloadBytes = maxPayloadBytes;
    }

    private static TransferReceipt readReceipt(ResultSet row, TransferRequest request, String hash)
            throws SQLException {
        if (row.getLong(1) != request.entityId()
                || !row.getString(2).equals(request.source().zoneId())
                || !row.getString(3).equals(request.source().workerId())
                || row.getLong(4) != request.source().epoch()
                || !row.getString(5).equals(request.targetZone())
                || row.getLong(6) != request.expectedRevision()
                || !row.getString(8).equals(hash)) {
            throw new WorldConflictException(
                    "Transfer request ID was already used for different data");
        }
        return new TransferReceipt(
                request.requestId(),
                request.entityId(),
                request.source().zoneId(),
                request.targetZone(),
                row.getLong(7));
    }

    private static int execute(Connection connection, String sql, Object... args)
            throws SQLException {
        try (var statement = prepare(connection, sql, args)) {
            return statement.executeUpdate();
        }
    }

    private static <T> T select(Connection connection, String sql, Row<T> reader, Object... args)
            throws SQLException {
        try (var statement = prepare(connection, sql, args);
                var rows = statement.executeQuery()) {
            return rows.next() ? reader.read(rows) : null;
        }
    }

    private static PreparedStatement prepare(Connection connection, String sql, Object... args)
            throws SQLException {
        var statement = connection.prepareStatement(sql);
        try {
            for (int i = 0; i < args.length; i++) {
                if (args[i] instanceof byte[] bytes) {
                    statement.setBytes(i + 1, bytes);
                } else {
                    statement.setObject(i + 1, args[i]);
                }
            }
            return statement;
        } catch (SQLException | RuntimeException failure) {
            try {
                statement.close();
            } catch (SQLException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private static long readDatabaseMillis(Connection connection) throws SQLException {
        boolean postgres = "PostgreSQL".equals(connection.getMetaData().getDatabaseProductName());
        String sql = postgres ? "SELECT clock_timestamp()" : "SELECT CURRENT_TIMESTAMP";
        return select(connection, sql, row -> row.getTimestamp(1).getTime());
    }

    private static long leaseMillis(Duration lease) {
        if (lease == null
                || lease.compareTo(Duration.ofMillis(1)) < 0
                || lease.compareTo(MAX_LEASE) > 0) {
            throw new IllegalArgumentException("Lease duration must be between 1 ms and 1 hour");
        }
        return lease.toMillis();
    }

    private static void requireEntity(long id, long revision) {
        if (id <= 0 || revision < 0) {
            throw new IllegalArgumentException("Invalid entity ID or revision");
        }
    }

    private static boolean live(ZoneLease lease, long now) {
        return lease != null && lease.expiresAtMillis() > now;
    }

    private static String fingerprint(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("The JVM does not provide SHA-256", exception);
        }
    }

    /**
     * Creates the schema and initializes this world. Run once from a deployment process. Existing
     * world data is retained.
     *
     * @throws SQLException if setup fails
     */
    public void initialize() throws SQLException {
        try (var connection = dataSource.getConnection();
                var schema = WorldStore.class.getResourceAsStream("/open-world-schema.sql")) {
            connection.setAutoCommit(true);
            String sql =
                    new String(
                            Objects.requireNonNull(schema).readAllBytes(), StandardCharsets.UTF_8);
            try (var statement = connection.createStatement()) {
                for (String command : sql.split(";")) {
                    if (!command.isBlank()) {
                        statement.execute(command);
                    }
                }
            }
            insertWorld(connection);
        } catch (IOException exception) {
            throw new SQLException("Unable to load the world schema", exception);
        }
    }

    /**
     * Initializes an empty world after the schema has been applied by a deployment account.
     * Requires insert permission on the world table and preserves existing data.
     *
     * @throws SQLException if setup fails
     */
    public void initializeWorld() throws SQLException {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            insertWorld(connection);
        }
    }

    /**
     * Reads the committed administrative layout, if this namespace is managed.
     *
     * @return the active layout name
     * @throws SQLException if lookup fails
     */
    public Optional<String> activeLayout() throws SQLException {
        return withWorldLock(false, (connection, now) -> readLayout(connection));
    }

    /**
     * Validates startup and optionally registers the default layout of a drained legacy world.
     * Fenced operations continue to validate the layout under the world row lock.
     *
     * @param initialLayout layout eligible for first registration, or null
     * @throws SQLException if validation or registration fails
     * @throws WorldConflictException if the startup layout is incompatible with storage
     */
    public void verifyLayout(String initialLayout) throws SQLException {
        withWorldLock(false, (connection, now) -> {
            var installed = readLayout(connection);
            if (installed.isEmpty()
                    && expectedLayout != null && expectedLayout.equals(initialLayout)) {
                requireDrained(liveZones(connection, now));
                installLayout(connection, initialLayout);
            } else {
                requireLayout(installed);
            }
            return null;
        });
    }

    /**
     * Plans or atomically applies a drained partition change. Committed payloads, revisions,
     * pending arrivals, tombstones and transfer receipts are retained.
     *
     * @param source expected current layout and valid current partitions
     * @param target requested layout and permitted target partitions
     * @param initialLayout default layout of an unmanaged namespace
     * @param destination maps a stored live entity to its new partition
     * @param apply whether to commit the change
     * @return the inspected layout, destination counts and commit status
     * @throws SQLException if storage fails
     * @throws WorldConflictException if ownership is active or inconsistent with the plan
     */
    public RepartitionResult repartition(PartitionLayout source, PartitionLayout target,
            String initialLayout, Function<StoredEntity, String> destination, boolean apply)
            throws SQLException {
        return repartitionLocked(source, target, initialLayout, destination, apply, null);
    }

    /**
     * Applies an operator-approved change with a guard and receipt under the world lock.
     *
     * @param source expected current layout and valid current partitions
     * @param target requested destination layout and permitted target partitions
     * @param initialLayout default layout of an unmanaged namespace
     * @param destination maps a stored live entity to its new partition
     * @param approval checks approval and records the result in the transaction
     * @return a new or previously committed result
     * @throws SQLException if storage fails
     */
    public RepartitionResult applyApprovedRepartition(PartitionLayout source,
            PartitionLayout target,
            String initialLayout, Function<StoredEntity, String> destination,
            RepartitionApproval approval)
            throws SQLException {
        return repartitionLocked(source, target, initialLayout, destination, true,
                Objects.requireNonNull(approval));
    }

    private RepartitionResult repartitionLocked(PartitionLayout source, PartitionLayout target,
            String initialLayout, Function<StoredEntity, String> destination, boolean apply,
            RepartitionApproval approval) throws SQLException {
        WorldIdentifiers.requireId(initialLayout);
        Objects.requireNonNull(destination, "destination");
        if (source.id().equals(target.id()) && approval == null) {
            throw new IllegalArgumentException("Expected distinct partition layouts");
        }
        return withWorldLock(false, (connection, now) -> {
            String active = readLayout(connection).orElse(initialLayout);
            if (approval != null) {
                RepartitionResult prior = approval.inspect(connection, active, now);
                if (prior != null) {
                    return prior;
                }
            }
            boolean unchanged = target.id().equals(active);
            if (!unchanged && !source.id().equals(active)) {
                throw new WorldConflictException("Cannot repartition from layout " + active);
            }
            boolean changing = apply && !unchanged;
            int live = liveZones(connection, now);
            if (changing || approval != null) {
                requireDrained(live);
            }
            if (changing) {
                prepareRetiredZones(connection, target);
            }
            var counts = new TreeMap<String, Long>();
            target.zones().forEach(zone -> counts.put(zone, 0L));
            long after = 0;
            while (true) {
                var page = repartitionPage(connection, after);
                if (page.isEmpty()) {
                    break;
                }
                for (var entity : page) {
                    String next = destination.apply(entity);
                    if (!(unchanged ? target : source).zones().contains(entity.zoneId())
                            || !target.zones().contains(next)
                            || (unchanged && !entity.zoneId().equals(next))) {
                        throw new WorldConflictException(
                                "Entity ownership is incompatible with the partition plan");
                    }
                    counts.merge(next, 1L, Long::sum);
                    if (changing && !entity.zoneId().equals(next)) {
                        changeOwner(connection, entity, next);
                    }
                    after = entity.entityId();
                }
            }
            if (changing) {
                installLayout(connection, target.id());
            }
            RepartitionResult result = new RepartitionResult(
                    changing ? target.id() : active, target.id(), live, counts, changing);
            if (approval != null) {
                approval.record(connection, result, now);
            }
            return result;
        });
    }

    /** Approval and receipt operations inside a repartition transaction. */
    public interface RepartitionApproval {

        /**
         * Validates approval and source authority or returns a previously committed result.
         *
         * @param connection transaction holding the world row lock
         * @param active current durable layout
         * @param now database time in epoch milliseconds
         * @return a prior receipt for this operation, or null to proceed
         * @throws SQLException if validation cannot read storage
         */
        RepartitionResult inspect(Connection connection, String active, long now)
                throws SQLException;

        /**
         * Stores the result before the same transaction commits.
         *
         * @param connection transaction holding the world row lock
         * @param result prepared repartition result
         * @param now database time in epoch milliseconds
         * @throws SQLException if the result cannot be stored
         */
        void record(Connection connection, RepartitionResult result, long now)
                throws SQLException;
    }

    private void changeOwner(Connection connection, StoredEntity entity, String target)
            throws SQLException {
        if (execute(connection,
                """
                        UPDATE tenio_world_entity SET zone_id = ?
                        WHERE world_id = ? AND entity_id = ? AND zone_id = ?
                          AND revision = ? AND deleted = FALSE
                        """, target, worldId, entity.entityId(), entity.zoneId(),
                entity.revision()) != 1) {
            throw new WorldConflictException("Entity ownership changed during repartition");
        }
    }

    private List<StoredEntity> repartitionPage(Connection connection, long after)
            throws SQLException {
        var page = new ArrayList<StoredEntity>();
        try (var statement = prepare(connection,
                """
                        SELECT entity_id, zone_id, revision, payload FROM tenio_world_entity
                        WHERE world_id = ? AND entity_id > ? AND deleted = FALSE
                        ORDER BY entity_id LIMIT ?
                        """, worldId, after, REPARTITION_PAGE_SIZE);
                var rows = statement.executeQuery()) {
            while (rows.next()) {
                page.add(new StoredEntity(rows.getLong(1), rows.getString(2),
                        rows.getLong(3), rows.getBytes(4)));
            }
        }
        return page;
    }

    private int liveZones(Connection connection, long now) throws SQLException {
        return select(connection,
                """
                        SELECT COUNT(*) FROM tenio_world_zone z JOIN tenio_world_worker w
                          ON z.world_id = w.world_id AND z.worker_id = w.worker_id
                        WHERE z.world_id = ? AND z.expires_at > ? AND w.expires_at > ?
                        """, row -> row.getInt(1), worldId, now, now);
    }

    private static void requireDrained(int live) {
        if (live != 0) {
            throw new WorldConflictException(
                    "Drain the world before repartitioning; active zone leases: " + live);
        }
    }

    private void prepareRetiredZones(Connection connection, PartitionLayout target)
            throws SQLException {
        int registered = execute(connection,
                """
                        INSERT INTO tenio_world_worker (world_id, worker_id, capacity, expires_at)
                        SELECT ?, ?, 1, 0 WHERE NOT EXISTS (
                            SELECT 1 FROM tenio_world_worker WHERE world_id = ? AND worker_id = ?)
                        """, worldId, RETIRED_WORKER, worldId, RETIRED_WORKER);
        if (registered == 0) {
            Long expires = select(connection,
                    """
                            SELECT expires_at FROM tenio_world_worker
                            WHERE world_id = ? AND worker_id = ?
                            """,
                    row -> row.getLong(1), worldId, RETIRED_WORKER);
            if (expires == null || expires != 0) {
                throw new WorldConflictException("Reserved layout worker ID is already in use");
            }
        }
        execute(connection,
                """
                UPDATE tenio_world_zone SET expires_at = 0, ready = FALSE, released_at = NULL
                WHERE world_id = ?
                """,
                worldId);
        for (String zone : target.zones()) {
            execute(connection,
                    """
                            INSERT INTO tenio_world_zone
                                (world_id, zone_id, worker_id, epoch, expires_at, ready)
                            SELECT ?, ?, ?, 1, 0, FALSE WHERE NOT EXISTS (
                                SELECT 1 FROM tenio_world_zone WHERE world_id = ? AND zone_id = ?)
                            """, worldId, zone, RETIRED_WORKER, worldId, zone);
        }
    }

    private Optional<String> readLayout(Connection connection) throws SQLException {
        return select(connection, "SELECT active_layout FROM tenio_world WHERE world_id = ?",
                row -> Optional.ofNullable(row.getString(1)), worldId);
    }

    private void installLayout(Connection connection, String layout) throws SQLException {
        execute(connection, "UPDATE tenio_world SET active_layout = ? WHERE world_id = ?",
                layout, worldId);
    }

    private void requireLayout(Optional<String> installed) {
        if (!Objects.equals(expectedLayout, installed.orElse(null))) {
            throw new WorldConflictException(
                    "Configured layout does not match the stored world layout. Active layout: "
                    + installed.orElse("unmanaged"));
        }
    }

    /**
     * A layout name and its complete partition directory.
     *
     * @param id stable layout identifier
     * @param zones complete set of allowed partition IDs
     */
    public record PartitionLayout(String id, Set<String> zones) {
        /** Validates the layout identifier and all partitions. */
        public PartitionLayout {
            WorldIdentifiers.requireId(id);
            zones = Set.copyOf(zones);
            if (zones.isEmpty()) {
                throw new IllegalArgumentException("A layout must contain at least one partition");
            }
            zones.forEach(WorldIdentifiers::requireId);
        }
    }

    /**
     * Result of a locked layout inspection or transition.
     *
     * @param activeLayout active layout after the operation
     * @param targetLayout requested destination layout
     * @param liveZones observed live lease count before the operation
     * @param owners resulting or planned live entity counts by destination partition
     * @param applied whether this operation committed a layout change
     */
    public record RepartitionResult(String activeLayout, String targetLayout, int liveZones,
            Map<String, Long> owners, boolean applied) {
        /** Captures an immutable layout result. */
        public RepartitionResult {
            owners = Map.copyOf(owners);
        }
    }

    private void insertWorld(Connection connection) throws SQLException {
        try {
            execute(connection, "INSERT INTO tenio_world (world_id) VALUES (?)", worldId);
        } catch (SQLException exception) {
            if (!"23505".equals(exception.getSQLState())) {
                throw exception;
            }
        }
    }

    /**
     * Registers or refreshes a worker. Use a unique process ID for each worker startup. An expired
     * worker ID cannot be revived.
     *
     * @param workerId process identifier
     * @param capacity maximum number of active zones assigned to this worker
     * @param duration heartbeat lease duration
     * @return worker lease deadline in database-clock milliseconds
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if the worker has expired or capacity is below active load
     */
    public long heartbeat(String workerId, int capacity, Duration duration) throws SQLException {
        WorldIdentifiers.requireId(workerId);
        long millis = leaseMillis(duration);
        if (capacity <= 0) {
            throw new IllegalArgumentException("Expected a positive worker capacity");
        }
        return transact(
                (connection, now) -> {
                    long until = Math.addExact(now, millis);
                    Long current =
                            select(
                                    connection,
                                    """
                                            SELECT expires_at FROM tenio_world_worker
                                            WHERE world_id = ? AND worker_id = ?
                                            """,
                                    row -> row.getLong(1),
                                    worldId,
                                    workerId);
                    if (current == null) {
                        execute(
                                connection,
                                "INSERT INTO tenio_world_worker VALUES (?, ?, ?, ?)",
                                worldId,
                                workerId,
                                capacity,
                                until);
                    } else {
                        if (current <= now || activeCount(connection, workerId, now) > capacity) {
                            throw new WorldConflictException(
                                    "Expired worker or capacity below active load");
                        }
                        execute(
                                connection,
                                """
                                        UPDATE tenio_world_worker SET capacity = ?, expires_at = ?
                                        WHERE world_id = ? AND worker_id = ?
                                        """,
                                capacity,
                                Math.max(current, until),
                                worldId,
                                workerId);
                        until = Math.max(current, until);
                    }
                    return until;
                });
    }

    /**
     * Assigns an inactive zone to an available live worker. Existing live assignments are returned
     * unchanged. Placement prefers the lowest used capacity ratio.
     *
     * @param zoneId   stable zone identifier
     * @param duration zone lease duration
     * @return assignment, or empty when no worker has capacity
     * @throws SQLException if the operation fails
     */
    public Optional<ZoneLease> allocate(String zoneId, Duration duration) throws SQLException {
        return allocateEligible(zoneId, null, duration);
    }

    /**
     * Allocates an inactive zone only to the nominated live worker when it has capacity.
     * An already live assignment is returned unchanged.
     *
     * @param zoneId stable zone identifier
     * @param workerId required worker for a new assignment
     * @param duration zone lease duration
     * @return existing live or new assignment, or empty when no suitable worker is available
     * @throws SQLException if storage fails
     */
    public Optional<ZoneLease> allocateForWorker(String zoneId, String workerId, Duration duration)
            throws SQLException {
        WorldIdentifiers.requireId(workerId);
        return allocateEligible(zoneId, workerId, duration);
    }

    private Optional<ZoneLease> allocateEligible(String zoneId, String workerId,
            Duration duration) throws SQLException {
        WorldIdentifiers.requireId(zoneId);
        long millis = leaseMillis(duration);
        return transact(
                (connection, now) -> {
                    var previous = readLease(connection, zoneId);
                    if (live(previous, now)) {
                        return Optional.of(previous);
                    }
                    var worker =
                            select(
                                    connection,
                                    """
                                            SELECT w.worker_id, w.expires_at
                                            FROM tenio_world_worker w
                                            LEFT JOIN tenio_world_zone z
                                              ON z.world_id = w.world_id
                                              AND z.worker_id = w.worker_id
                                              AND z.expires_at > ?
                                            WHERE w.world_id = ? AND w.expires_at > ?
                                              AND w.worker_id = COALESCE(?, w.worker_id)
                                            GROUP BY w.worker_id, w.capacity, w.expires_at
                                            HAVING COUNT(z.zone_id) < w.capacity
                                            ORDER BY CAST(COUNT(z.zone_id) AS DOUBLE PRECISION)
                                                     / w.capacity, w.worker_id
                                            LIMIT 1
                                            """,
                                    row -> new Worker(row.getString(1), row.getLong(2)),
                                    now,
                                    worldId,
                                    now,
                                    workerId);
                    if (worker == null) {
                        return Optional.empty();
                    }
                    long epoch = previous == null ? 1 : Math.incrementExact(previous.epoch());
                    long deadline = Math.min(worker.deadline(), Math.addExact(now, millis));
                    if (previous == null) {
                        execute(
                                connection,
                                """
                                INSERT INTO tenio_world_zone
                                    (world_id, zone_id, worker_id, epoch, expires_at, ready)
                                VALUES (?, ?, ?, ?, ?, FALSE)
                                """,
                                worldId,
                                zoneId,
                                worker.id(),
                                epoch,
                                deadline);
                    } else {
                        execute(
                                connection,
                                """
                                        UPDATE tenio_world_zone
                                        SET worker_id = ?, epoch = ?,
                                            expires_at = ?, ready = FALSE, released_at = NULL
                                        WHERE world_id = ? AND zone_id = ?
                                        """,
                                worker.id(),
                                epoch,
                                deadline,
                                worldId,
                                zoneId);
                    }
                    return Optional.of(
                            new ZoneLease(worldId, zoneId, worker.id(), epoch, deadline));
                });
    }

    /**
     * Resolves the latest route after the assigned worker has restored and published the zone.
     *
     * @param zoneId stable zone identifier
     * @return ready lease, or empty for an unready or expired zone
     * @throws SQLException if lookup fails
     */
    public Optional<ZoneLease> route(String zoneId) throws SQLException {
        WorldIdentifiers.requireId(zoneId);
        return transact(
                (connection, now) -> {
                    var lease = readLease(connection, zoneId);
                    return live(lease, now) && ready(connection, zoneId)
                            ? Optional.of(lease)
                            : Optional.empty();
                });
    }

    /**
     * Lists live, ready zone IDs for a bounded world availability view.
     *
     * @param limit maximum zone IDs to return, between 1 and 1000
     * @return immutable list sorted by zone ID
     * @throws SQLException if lookup fails
     */
    public List<String> readyZones(int limit) throws SQLException {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Invalid ready zone limit");
        }
        return transact(
                (connection, now) -> {
                    var zones = new ArrayList<String>();
                    try (var statement =
                                 prepare(
                                         connection,
                                         """
                                                 SELECT z.zone_id FROM tenio_world_zone z
                                                 JOIN tenio_world_worker w
                                                   ON z.world_id = w.world_id
                                                   AND z.worker_id = w.worker_id
                                                 WHERE z.world_id = ? AND z.ready = TRUE
                                                   AND z.expires_at > ? AND w.expires_at > ?
                                                 ORDER BY z.zone_id LIMIT ?
                                                 """,
                                         worldId, now, now, limit);
                         var rows = statement.executeQuery()) {
                        while (rows.next()) {
                            zones.add(rows.getString(1));
                        }
                    }
                    return List.copyOf(zones);
                });
    }

    /**
     * Lists the next page of live assignments for a worker, including zones awaiting restore.
     *
     * @param workerId  process identifier
     * @param afterZone exclusive zone identifier cursor, or the empty string for the first page
     * @param limit     page size between 1 and 1000
     * @return immutable page sorted by zone identifier
     * @throws SQLException if lookup fails
     */
    public List<ZoneLease> assignments(String workerId, String afterZone, int limit)
            throws SQLException {
        WorldIdentifiers.requireId(workerId);
        Objects.requireNonNull(afterZone, "afterZone");
        if (!afterZone.isEmpty()) {
            WorldIdentifiers.requireId(afterZone);
        }
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Invalid assignment page size");
        }
        return transact(
                (connection, now) -> {
                    var page = new ArrayList<ZoneLease>();
                    try (var statement =
                                 prepare(
                                         connection,
                                         """
                                                 SELECT z.zone_id, z.epoch,
                                                        LEAST(z.expires_at, w.expires_at)
                                                 FROM tenio_world_zone z JOIN tenio_world_worker w
                                                   ON z.world_id = w.world_id
                                                   AND z.worker_id = w.worker_id
                                                 WHERE z.world_id = ? AND z.worker_id = ?
                                                   AND z.zone_id > ?
                                                   AND z.expires_at > ? AND w.expires_at > ?
                                                 ORDER BY z.zone_id LIMIT ?
                                                 """,
                                         worldId,
                                         workerId,
                                         afterZone,
                                         now,
                                         now,
                                         limit);
                         var rows = statement.executeQuery()) {
                        while (rows.next()) {
                            page.add(
                                    new ZoneLease(
                                            worldId,
                                            rows.getString(1),
                                            workerId,
                                            rows.getLong(2),
                                            rows.getLong(3)));
                        }
                    }
                    return List.copyOf(page);
                });
    }

    /**
     * Publishes or withdraws a zone route without surrendering the assignment. Publish only after
     * restore completes. Withdraw before draining application traffic.
     *
     * @param lease active assignment token
     * @param ready whether the zone can accept routed gameplay
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if the assignment is stale
     */
    public void setReady(ZoneLease lease, boolean ready) throws SQLException {
        transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    execute(
                            connection,
                            """
                                    UPDATE tenio_world_zone SET ready = ?
                                    WHERE world_id = ? AND zone_id = ?
                                    """,
                            ready,
                            worldId,
                            lease.zoneId());
                    return null;
                });
    }

    /**
     * Extends an active zone lease, capped at its worker lease.
     *
     * @param lease    active assignment token
     * @param duration extension measured from now
     * @return renewed lease with the same epoch
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if the assignment is stale
     */
    public ZoneLease renew(ZoneLease lease, Duration duration) throws SQLException {
        long millis = leaseMillis(duration);
        return transact(
                (connection, now) -> {
                    var current = requireLease(connection, lease, now);
                    Long workerDeadline =
                            select(
                                    connection,
                                    """
                                            SELECT expires_at FROM tenio_world_worker
                                            WHERE world_id = ? AND worker_id = ?
                                            """,
                                    row -> row.getLong(1),
                                    worldId,
                                    current.workerId());
                    long deadline =
                            Math.min(
                                    Objects.requireNonNull(workerDeadline),
                                    Math.max(
                                            current.expiresAtMillis(), Math.addExact(now, millis)));
                    execute(
                            connection,
                            """
                                    UPDATE tenio_world_zone SET expires_at = ?
                                    WHERE world_id = ? AND zone_id = ?
                                    """,
                            deadline,
                            worldId,
                            current.zoneId());
                    return new ZoneLease(
                            worldId,
                            current.zoneId(),
                            current.workerId(),
                            current.epoch(),
                            deadline);
                });
    }

    /**
     * Releases an assignment after application input and final checkpoint work have stopped.
     *
     * @param lease active assignment token
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if the assignment is stale
     */
    public void release(ZoneLease lease) throws SQLException {
        release(lease, true);
    }

    /**
     * Releases a lease and optionally records an orderly drain for approved repartitioning.
     *
     * @param lease active assignment token
     * @param drained whether final accepted work was flushed
     * @throws SQLException if the operation fails
     */
    public void release(ZoneLease lease, boolean drained) throws SQLException {
        transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    execute(
                            connection,
                            """
                                    UPDATE tenio_world_zone
                                    SET expires_at = ?, ready = FALSE, released_at = ?
                                    WHERE world_id = ? AND zone_id = ?
                                    """,
                            now,
                            drained ? now : null,
                            worldId,
                            lease.zoneId());
                    return null;
                });
    }

    /**
     * Creates or checkpoints an entity under a live zone assignment.
     *
     * @param lease            authoritative assignment token
     * @param entityId         durable entity identifier
     * @param expectedRevision zero for an unused ID, otherwise the last stored revision
     * @param payload          complete snapshot bytes
     * @return new revision
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if ownership or revision changed
     */
    public long checkpoint(ZoneLease lease, long entityId, long expectedRevision, byte[] payload)
            throws SQLException {
        return writeEntity(lease, entityId, expectedRevision, checkedPayload(payload), false);
    }

    /**
     * Persists a tombstone that prevents stale retries from recreating a removed entity.
     *
     * @param lease            authoritative assignment token
     * @param entityId         entity to remove
     * @param expectedRevision current positive revision
     * @return tombstone revision
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if ownership or revision changed
     */
    public long delete(ZoneLease lease, long entityId, long expectedRevision) throws SQLException {
        if (expectedRevision <= 0) {
            throw new IllegalArgumentException("Deletion requires a stored entity revision");
        }
        return writeEntity(lease, entityId, expectedRevision, EMPTY_PAYLOAD, true);
    }

    /**
     * Reads a page of live checkpoints for a zone. Use the last returned ID as the next cursor.
     * Pages reflect the database at the time of each call and do not form a frozen snapshot.
     *
     * @param lease   authoritative assignment token
     * @param afterId exclusive cursor, or zero to start
     * @param limit   page size between 1 and 1000
     * @return immutable page sorted by entity ID
     * @throws SQLException           if the operation fails
     * @throws WorldConflictException if the assignment is stale
     */
    public List<StoredEntity> restore(ZoneLease lease, long afterId, int limit)
            throws SQLException {
        if (afterId < 0 || limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Invalid restore page bounds");
        }
        return transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    var page = new ArrayList<StoredEntity>();
                    try (var statement =
                                 prepare(
                                         connection,
                                         """
                                                 SELECT entity_id, revision, payload
                                                 FROM tenio_world_entity
                                                 WHERE world_id = ? AND zone_id = ?
                                                   AND entity_id > ? AND deleted = FALSE
                                                 ORDER BY entity_id LIMIT ?
                                                 """,
                                         worldId,
                                         lease.zoneId(),
                                         afterId,
                                         limit);
                         var rows = statement.executeQuery()) {
                        while (rows.next()) {
                            page.add(
                                    new StoredEntity(
                                            rows.getLong(1),
                                            lease.zoneId(),
                                            rows.getLong(2),
                                            rows.getBytes(3)));
                        }
                    }
                    return List.copyOf(page);
                });
    }

    /**
     * Reads one entity owned by an active zone, for targeted import after a transfer.
     *
     * @param lease    destination assignment token
     * @param entityId durable entity identifier
     * @return current checkpoint, or empty if absent, deleted, or owned by another zone
     * @throws SQLException if the operation fails
     */
    public Optional<StoredEntity> load(ZoneLease lease, long entityId) throws SQLException {
        requireEntity(entityId, 0);
        return transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    return Optional.ofNullable(
                            select(
                                    connection,
                                    """
                                            SELECT revision, payload FROM tenio_world_entity
                                            WHERE world_id = ? AND zone_id = ?
                                              AND entity_id = ? AND deleted = FALSE
                                            """,
                                    row ->
                                            new StoredEntity(
                                                    entityId,
                                                    lease.zoneId(),
                                                    row.getLong(1),
                                                    row.getBytes(2)),
                                    worldId,
                                    lease.zoneId(),
                                    entityId));
                });
    }

    /**
     * Resolves the durable owner of an existing entity, including while its zone is not ready. Use
     * {@link #route(String)} to confirm a live destination before routing a session.
     *
     * @param entityId durable entity identifier
     * @return durable owner zone ID, or empty when absent or deleted
     * @throws SQLException if lookup fails
     */
    public Optional<String> owner(long entityId) throws SQLException {
        requireEntity(entityId, 0);
        return transact(
                (connection, now) ->
                        Optional.ofNullable(
                                select(
                                        connection,
                                        """
                                                SELECT zone_id FROM tenio_world_entity
                                                WHERE world_id = ? AND entity_id = ?
                                                  AND deleted = FALSE
                                                """,
                                        row -> row.getString(1),
                                        worldId,
                                        entityId)));
    }

    /**
     * Reads a bounded page of arrivals awaiting import confirmation. Polling recovers transfers
     * after a missed notification or process restart. Repeat the scan from zero to find arrivals
     * committed behind the cursor.
     *
     * @param lease   active destination assignment
     * @param afterId exclusive entity ID cursor, or zero to start
     * @param limit   page size between 1 and 1000
     * @return arrivals in entity ID order
     * @throws SQLException if reading fails
     */
    public List<WorldArrival> arrivals(ZoneLease lease, long afterId, int limit)
            throws SQLException {
        if (afterId < 0 || limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Invalid arrival page bounds");
        }
        return transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    var page = new ArrayList<WorldArrival>();
                    try (var statement =
                                 prepare(
                                         connection,
                                         """
                                                 SELECT entity_id, revision, payload, arrival_id
                                                 FROM tenio_world_entity
                                                 WHERE world_id = ? AND zone_id = ?
                                                   AND arrival_id IS NOT NULL AND entity_id > ?
                                                 ORDER BY entity_id LIMIT ?
                                                 """,
                                         worldId,
                                         lease.zoneId(),
                                         afterId,
                                         limit);
                         var rows = statement.executeQuery()) {
                        while (rows.next()) {
                            var state =
                                    new StoredEntity(
                                            rows.getLong(1),
                                            lease.zoneId(),
                                            rows.getLong(2),
                                            rows.getBytes(3));
                            page.add(new WorldArrival(UUID.fromString(rows.getString(4)), state));
                        }
                    }
                    return List.copyOf(page);
                });
    }

    /**
     * Clears the pending arrival after the destination writer has installed the entity. A durable
     * checkpoint remains available even if the worker crashes after acknowledgment.
     *
     * @param lease   active destination assignment used by the importer
     * @param arrival pending arrival to acknowledge
     * @return true when a matching pending arrival was cleared
     * @throws SQLException if acknowledgment fails
     */
    public boolean acknowledgeArrival(ZoneLease lease, WorldArrival arrival) throws SQLException {
        Objects.requireNonNull(arrival, "arrival");
        return transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    var state = arrival.entity();
                    if (!lease.zoneId().equals(state.zoneId())) {
                        return false;
                    }
                    return execute(
                            connection,
                            """
                                    UPDATE tenio_world_entity SET arrival_id = NULL
                                    WHERE world_id = ? AND zone_id = ? AND entity_id = ?
                                      AND revision = ? AND arrival_id = ?
                                      AND deleted = FALSE
                                    """,
                            worldId,
                            lease.zoneId(),
                            state.entityId(),
                            state.revision(),
                            arrival.requestId().toString())
                            == 1;
                });
    }

    /**
     * Atomically changes the durable owner and records a receipt. A retry of the same request
     * returns the original receipt even after the original source lease expires.
     *
     * @param request authorized handoff, captured after source gameplay is quiesced
     * @return durable transfer receipt
     * @throws SQLException           if the operation fails or the commit outcome is unknown
     * @throws WorldConflictException if source ownership, revision or live routing changed
     */
    public TransferReceipt transfer(TransferRequest request) throws SQLException {
        return transferIfReady(request).orElseThrow(
                () -> new WorldConflictException("Destination has no active route"));
    }

    /**
     * Attempts an idempotent transfer while requiring a live destination in the same transaction.
     * A known prior commit takes precedence over current route readiness.
     *
     * @param request authorized handoff after source gameplay is quiesced
     * @return durable receipt, or empty when no commit exists and the destination is unready
     * @throws SQLException if the operation fails or the commit outcome is unknown
     * @throws WorldConflictException if source ownership or revision changed
     */
    public Optional<TransferReceipt> transferIfReady(TransferRequest request) throws SQLException {
        Objects.requireNonNull(request, "request");
        var payload = checkedPayload(request.payload());
        String hash = fingerprint(payload);
        var source = request.source();
        requireWorld(source);
        return transact(
                (connection, now) -> {
                    String requestId = request.requestId().toString();
                    var receipt =
                            select(
                                    connection,
                                    """
                                            SELECT entity_id, source_zone, source_worker,
                                                   source_epoch, target_zone,
                                                   expected_revision, result_revision, payload_hash
                                            FROM tenio_world_transfer
                                            WHERE world_id = ? AND request_id = ?
                                            """,
                                    row -> readReceipt(row, request, hash),
                                    worldId,
                                    requestId);
                    if (receipt != null) {
                        return Optional.of(receipt);
                    }
                    requireLease(connection, source, now);
                    if (!live(readLease(connection, request.targetZone()), now)
                            || !ready(connection, request.targetZone())) {
                        return Optional.empty();
                    }
                    long revision = Math.incrementExact(request.expectedRevision());
                    replaceEntity(
                            connection,
                            source.zoneId(),
                            request.targetZone(),
                            request.entityId(),
                            request.expectedRevision(),
                            revision,
                            payload,
                            false,
                            requestId);
                    execute(
                            connection,
                            """
                                    INSERT INTO tenio_world_transfer
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                            worldId,
                            requestId,
                            request.entityId(),
                            source.zoneId(),
                            source.workerId(),
                            source.epoch(),
                            request.targetZone(),
                            request.expectedRevision(),
                            revision,
                            hash);
                    return Optional.of(new TransferReceipt(
                            request.requestId(),
                            request.entityId(),
                            source.zoneId(),
                            request.targetZone(),
                            revision));
                });
    }

    private long writeEntity(
            ZoneLease lease, long entityId, long expectedRevision, byte[] payload, boolean deleted)
            throws SQLException {
        requireEntity(entityId, expectedRevision);
        long revision = Math.incrementExact(expectedRevision);
        return transact(
                (connection, now) -> {
                    requireLease(connection, lease, now);
                    if (expectedRevision == 0) {
                        var existing =
                                select(
                                        connection,
                                        """
                                                SELECT revision FROM tenio_world_entity
                                                WHERE world_id = ? AND entity_id = ?
                                                """,
                                        row -> row.getLong(1),
                                        worldId,
                                        entityId);
                        if (existing != null) {
                            throw new WorldConflictException("Entity ID has already been used");
                        }
                        execute(
                                connection,
                                "INSERT INTO tenio_world_entity VALUES (?, ?, ?, ?, ?, ?, NULL)",
                                worldId,
                                entityId,
                                lease.zoneId(),
                                revision,
                                false,
                                payload);
                    } else {
                        replaceEntity(
                                connection,
                                lease.zoneId(),
                                lease.zoneId(),
                                entityId,
                                expectedRevision,
                                revision,
                                payload,
                                deleted,
                                null);
                    }
                    return revision;
                });
    }

    private void replaceEntity(
            Connection connection,
            String sourceZone,
            String targetZone,
            long entityId,
            long expected,
            long revision,
            byte[] payload,
            boolean deleted,
            String arrivalId)
            throws SQLException {
        int affected =
                execute(
                        connection,
                        """
                                UPDATE tenio_world_entity
                                SET zone_id = ?, revision = ?, deleted = ?, payload = ?,
                                    arrival_id = ?
                                WHERE world_id = ? AND entity_id = ? AND zone_id = ?
                                  AND revision = ? AND deleted = FALSE AND arrival_id IS NULL
                                """,
                        targetZone,
                        revision,
                        deleted,
                        payload,
                        arrivalId,
                        worldId,
                        entityId,
                        sourceZone,
                        expected);
        if (affected != 1) {
            throw new WorldConflictException(
                    "Entity ownership, revision or arrival state has changed");
        }
    }

    private ZoneLease requireLease(Connection connection, ZoneLease token, long now)
            throws SQLException {
        requireWorld(token);
        var current = readLease(connection, token.zoneId());
        if (!live(current, now)
                || current.epoch() != token.epoch()
                || !current.workerId().equals(token.workerId())) {
            throw new WorldConflictException("Stale zone lease");
        }
        return current;
    }

    private void requireWorld(ZoneLease lease) {
        if (!worldId.equals(Objects.requireNonNull(lease, "lease").worldId())) {
            throw new WorldConflictException("Lease belongs to another world");
        }
    }

    private boolean ready(Connection connection, String zoneId) throws SQLException {
        return Boolean.TRUE.equals(
                select(
                        connection,
                        """
                                SELECT ready FROM tenio_world_zone
                                WHERE world_id = ? AND zone_id = ?
                                """,
                        row -> row.getBoolean(1),
                        worldId,
                        zoneId));
    }

    private ZoneLease readLease(Connection connection, String zoneId) throws SQLException {
        return select(
                connection,
                """
                        SELECT z.worker_id, z.epoch, LEAST(z.expires_at, w.expires_at)
                        FROM tenio_world_zone z JOIN tenio_world_worker w
                          ON z.world_id = w.world_id AND z.worker_id = w.worker_id
                        WHERE z.world_id = ? AND z.zone_id = ?
                        """,
                row -> new ZoneLease(
                        worldId, zoneId, row.getString(1), row.getLong(2), row.getLong(3)),
                worldId,
                zoneId);
    }

    private long activeCount(Connection connection, String workerId, long now) throws SQLException {
        return select(
                connection,
                """
                        SELECT COUNT(*) FROM tenio_world_zone WHERE world_id = ? AND worker_id = ?
                        AND expires_at > ?
                        """,
                row -> row.getLong(1),
                worldId,
                workerId,
                now);
    }

    private <T> T transact(Transaction<T> operation) throws SQLException {
        return withWorldLock(true, operation);
    }

    private <T> T withWorldLock(boolean verify, Transaction<T> operation) throws SQLException {
        try (var connection = dataSource.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                var found =
                        select(
                                connection,
                                """
                                        SELECT active_layout FROM tenio_world
                                        WHERE world_id = ? FOR UPDATE
                                        """,
                                row -> Optional.ofNullable(row.getString(1)),
                                worldId);
                if (found == null) {
                    throw new SQLException("The world must be initialized before use");
                }
                if (verify) {
                    requireLayout(found);
                }
                T result = operation.run(connection, clock.now(connection));
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        }
    }

    private byte[] checkedPayload(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        if (payload.length > maxPayloadBytes) {
            throw new IllegalArgumentException("Payload exceeds the configured byte limit");
        }
        return payload.clone();
    }

    @FunctionalInterface
    private interface Row<T> {
        T read(ResultSet row) throws SQLException;
    }

    @FunctionalInterface
    private interface Transaction<T> {
        T run(Connection connection, long now) throws SQLException;
    }

    @FunctionalInterface
    interface DatabaseClock {
        long now(Connection connection) throws SQLException;
    }

    private record Worker(String id, long deadline) {
    }
}
