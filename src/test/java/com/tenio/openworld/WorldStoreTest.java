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

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class WorldStoreTest {

    private static final Duration LEASE = Duration.ofSeconds(10);
    private static final byte[] FIRST = {1, 2, 3};
    private static final byte[] ARRIVAL = {4, 5};
    private final AtomicLong now = new AtomicLong(1000);

    @TempDir
    Path temporaryDirectory;

    private static String memoryUrl() {
        return "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1";
    }

    private static JdbcDataSource dataSource(String url) {
        var source = new JdbcDataSource();
        source.setURL(url);
        return source;
    }

    private static ZoneLease workerAndZone(
            WorldStore store, String worker, String zone, int capacity)
            throws SQLException {
        store.heartbeat(worker, capacity, LEASE);
        var lease = store.allocate(zone, LEASE).orElseThrow();
        store.setReady(lease, true);
        return lease;
    }

    @Test
    void repartitionRequiresDrainAndFencesFormerLayout() throws SQLException {
        var db = dataSource(memoryUrl());
        var store = new WorldStore(db, "world", 64, "starter");
        store.initialize();
        store.verifyLayout("starter");
        final var source = new WorldStore.PartitionLayout("starter", Set.of("town"));
        final var target = new WorldStore.PartitionLayout("expanded", Set.of("east", "west"));
        var lease = workerAndZone(store, "worker", "town", 2);
        store.checkpoint(lease, 42, 0, FIRST);

        var plan = store.repartition(source, target, "starter", entity -> "east", false);
        assertFalse(plan.applied());
        assertEquals(1, plan.liveZones());
        assertEquals(1L, plan.owners().get("east"));
        assertEquals(0L, plan.owners().get("west"));
        assertThrows(WorldConflictException.class,
                () -> store.repartition(source, target, "starter", entity -> "east", true));
        store.release(lease, true);
        assertTrue(store.repartition(source, target, "starter", entity -> "east", true).applied());
        assertEquals("expanded", store.activeLayout().orElseThrow());
        assertThrows(WorldConflictException.class, () -> store.verifyLayout("starter"));
        assertThrows(WorldConflictException.class, () -> store.heartbeat("worker", 2, LEASE));

        var next = new WorldStore(db, "world", 64, "expanded");
        next.verifyLayout("starter");
        assertFalse(next.repartition(source, target, "starter", entity -> "east", true).applied());
        var east = workerAndZone(next, "worker", "east", 2);
        var saved = next.load(east, 42).orElseThrow();
        assertEquals(1, saved.revision());
        assertArrayEquals(FIRST, saved.payload());
    }

    @Test
    void invalidDestinationRollsBackEarlierOwnershipChanges() throws SQLException {
        var db = dataSource(memoryUrl());
        var store = new WorldStore(db, "world", 64, "starter");
        store.initialize();
        store.verifyLayout("starter");
        final var source = new WorldStore.PartitionLayout("starter", Set.of("town"));
        final var target = new WorldStore.PartitionLayout("expanded", Set.of("east"));
        var lease = workerAndZone(store, "worker", "town", 1);
        store.checkpoint(lease, 1, 0, FIRST);
        store.checkpoint(lease, 2, 0, ARRIVAL);
        store.release(lease, true);
        assertThrows(WorldConflictException.class, () -> store.repartition(source, target,
                "starter", entity -> entity.entityId() == 1 ? "east" : "unknown", true));
        assertEquals("starter", store.activeLayout().orElseThrow());
        var restored = workerAndZone(store, "worker", "town", 1);
        assertArrayEquals(FIRST, store.load(restored, 1).orElseThrow().payload());
        assertArrayEquals(ARRIVAL, store.load(restored, 2).orElseThrow().payload());
    }

    @Test
    void restoresFromFileAfterShutdownAndFencesFormerOwner() throws Exception {
        String url = "jdbc:h2:file:" + temporaryDirectory.resolve("world") + ";MODE=PostgreSQL";
        var first = store(url, "world");
        first.initialize();
        first.heartbeat("worker-one", 1, LEASE);
        var old = first.allocate("town", LEASE).orElseThrow();
        assertEquals(1, first.checkpoint(old, 42, 0, FIRST));
        try (var connection = dataSource(url).getConnection();
                var statement = connection.createStatement()) {
            statement.execute("SHUTDOWN");
        }
        now.addAndGet(LEASE.toMillis());
        var restarted = store(url, "world");
        restarted.initialize();
        restarted.heartbeat("worker-two", 1, LEASE);
        var current = restarted.allocate("town", LEASE).orElseThrow();
        assertEquals(2, current.epoch());
        assertTrue(restarted.route("town").isEmpty());
        assertThrows(WorldConflictException.class, () -> first.checkpoint(old, 42, 1, FIRST));
        assertArrayEquals(FIRST, restarted.restore(current, 0, 100).getFirst().payload());
        restarted.setReady(current, true);
        assertEquals(current, restarted.route("town").orElseThrow());
    }

    @Test
    void paginatesRestorationAndKeepsTombstones() throws Exception {
        var store = isolatedStore();
        var lease = workerAndZone(store, "worker", "town", 1);
        byte[] bytes = {1, 2, 3};
        store.checkpoint(lease, 5, 0, bytes);
        bytes[0] = 100;
        store.checkpoint(lease, 7, 0, FIRST);
        store.checkpoint(lease, 9, 0, FIRST);
        var entry = store.restore(lease, 0, 1).getFirst();
        entry.payload()[0] = 100;
        assertArrayEquals(FIRST, entry.payload());
        assertEquals(7, store.restore(lease, 5, 1).getFirst().entityId());
        assertEquals(2, store.delete(lease, 7, 1));
        assertEquals(9, store.restore(lease, 5, 1).getFirst().entityId());
        assertTrue(store.load(lease, 7).isEmpty());
        assertThrows(WorldConflictException.class, () -> store.checkpoint(lease, 7, 0, FIRST));
        assertThrows(WorldConflictException.class, () -> store.checkpoint(lease, 7, 2, FIRST));
        assertThrows(
                IllegalArgumentException.class, () -> store.checkpoint(lease, 10, 0, new byte[65]));
    }

    @Test
    void allocatesWithinCapacityAndDoesNotRouteUntilReady() throws Exception {
        var store = isolatedStore();
        store.heartbeat("alpha", 1, LEASE);
        store.heartbeat("beta", 2, LEASE);
        var one = store.allocate("one", LEASE).orElseThrow();
        var two = store.allocate("two", LEASE).orElseThrow();
        assertEquals("alpha", one.workerId());
        assertEquals("beta", two.workerId());
        assertTrue(store.route("one").isEmpty());
        assertEquals(one, store.assignments("alpha", "", 1).getFirst());
        assertTrue(store.assignments("alpha", "one", 1).isEmpty());
        store.setReady(one, true);
        assertEquals(one, store.route("one").orElseThrow());
        var three = store.allocate("three", LEASE).orElseThrow();
        assertEquals("beta", three.workerId());
        assertTrue(store.allocate("four", LEASE).isEmpty());
        assertThrows(WorldConflictException.class, () -> store.heartbeat("beta", 1, LEASE));
        store.release(one);
        assertTrue(store.route("one").isEmpty());
        var again = store.allocate("one", LEASE).orElseThrow();
        assertEquals(2, again.epoch());
        assertThrows(WorldConflictException.class, () -> store.setReady(one, true));
        assertTrue(store.route("one").isEmpty());
    }

    @Test
    void renewsOnlyWhenWorkerIsLiveAndRejectsCrossWorldTokens() throws Exception {
        String url = memoryUrl();
        var original = store(url, "first");
        var other = store(url, "second");
        original.initialize();
        other.initializeWorld();
        var first = workerAndZone(original, "worker", "town", 1);
        var otherLease = workerAndZone(other, "worker", "town", 1);
        assertThrows(WorldConflictException.class, () -> other.checkpoint(first, 1, 0, FIRST));
        assertEquals(1, other.checkpoint(otherLease, 1, 0, FIRST));
        now.addAndGet(1000);
        assertEquals(first.expiresAtMillis(), original.renew(first, LEASE).expiresAtMillis());
        original.heartbeat("worker", 1, LEASE);
        var renewed = original.renew(first, LEASE);
        assertTrue(renewed.expiresAtMillis() > first.expiresAtMillis());
        original.checkpoint(first, 1, 0, FIRST);
        now.set(renewed.expiresAtMillis());
        assertThrows(WorldConflictException.class, () -> original.renew(first, LEASE));
        assertThrows(WorldConflictException.class, () -> original.heartbeat("worker", 1, LEASE));
    }

    @Test
    void transferCommitsOnceAndPreservesSourceOnRejection() throws Exception {
        String url = memoryUrl();
        var sourceStore = store(url, "world");
        var targetStore = store(url, "world");
        sourceStore.initialize();
        var source = workerAndZone(sourceStore, "worker-one", "town", 1);
        var target = workerAndZone(targetStore, "worker-two", "forest", 1);
        targetStore.setReady(target, false);
        sourceStore.checkpoint(source, 5, 0, FIRST);
        var request = new TransferRequest(UUID.randomUUID(), source, "forest", 5, 1, ARRIVAL);
        assertThrows(WorldConflictException.class, () -> sourceStore.transfer(request));
        assertTrue(sourceStore.load(source, 5).isPresent());
        targetStore.setReady(target, true);
        var receipt = sourceStore.transfer(request);
        assertEquals(2, receipt.revision());
        assertTrue(sourceStore.load(source, 5).isEmpty());
        assertEquals("forest", targetStore.owner(5).orElseThrow());
        assertArrayEquals(ARRIVAL, targetStore.load(target, 5).orElseThrow().payload());
        var pending = targetStore.arrivals(target, 0, 1).getFirst();
        assertEquals(request.requestId(), pending.requestId());
        assertThrows(
                WorldConflictException.class, () -> targetStore.checkpoint(target, 5, 2, FIRST));
        assertFalse(sourceStore.acknowledgeArrival(source, pending));
        assertTrue(targetStore.acknowledgeArrival(target, pending));
        assertFalse(targetStore.acknowledgeArrival(target, pending));
        assertTrue(targetStore.arrivals(target, 0, 1).isEmpty());
        assertEquals(3, targetStore.checkpoint(target, 5, 2, FIRST));
        assertThrows(
                WorldConflictException.class, () -> sourceStore.checkpoint(source, 5, 1, FIRST));
        var different = new TransferRequest(request.requestId(), source, "forest", 5, 1, FIRST);
        assertThrows(WorldConflictException.class, () -> targetStore.transfer(different));
        now.addAndGet(LEASE.toMillis());
        assertEquals(receipt, targetStore.transfer(request));
    }

    @Test
    void concurrentPlacementAndCompetingTransfersDoNotDoubleCommit() throws Exception {
        String url = memoryUrl();
        var coordinator = store(url, "world");
        coordinator.initialize();
        var source = workerAndZone(coordinator, "source-worker", "source", 1);
        var first = workerAndZone(coordinator, "first-worker", "first", 1);
        var second = workerAndZone(coordinator, "second-worker", "second", 1);
        coordinator.heartbeat("extra", 3, LEASE);
        try (var executor = Executors.newFixedThreadPool(8)) {
            var gate = new CountDownLatch(1);
            var allocations = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (int i = 0; i < 8; i++) {
                String zone = "new-" + i;
                allocations.add(
                        executor.submit(
                                () -> {
                                    gate.await();
                                    return store(url, "world").allocate(zone, LEASE).isPresent();
                                })
                );
            }
            gate.countDown();
            int assigned = 0;
            for (var future : allocations) {
                if (future.get(10, TimeUnit.SECONDS)) {
                    assigned++;
                }
            }
            assertEquals(3, assigned);

            coordinator.checkpoint(source, 3, 0, FIRST);
            var start = new CountDownLatch(1);
            var left = executor.submit(
                    () -> {
                        start.await();
                        return transferOrReject(url, source, first.zoneId());
                    }
            );
            var right = executor.submit(
                    () -> {
                        start.await();
                        return transferOrReject(url, source, second.zoneId());
                    }
            );
            start.countDown();
            assertTrue(left.get(10, TimeUnit.SECONDS) ^ right.get(10, TimeUnit.SECONDS));
            assertFalse(coordinator.load(source, 3).isPresent());
            assertTrue(
                    coordinator.load(first, 3).isPresent()
                            ^ coordinator.load(second, 3).isPresent());
        }
    }

    @Test
    void rollsBackOwnerChangeWhenReceiptWriteFails() throws Exception {
        String url = memoryUrl();
        var store = store(url, "world");
        store.initialize();
        var source = workerAndZone(store, "source-worker", "source", 1);
        final var target = workerAndZone(store, "target-worker", "target", 1);
        store.checkpoint(source, 5, 0, FIRST);
        try (var connection = dataSource(url).getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    """
                            ALTER TABLE tenio_world_transfer
                            ADD CONSTRAINT test_reject CHECK (result_revision < 2)
                            """);
        }
        var request = new TransferRequest(UUID.randomUUID(), source, "target", 5, 1, ARRIVAL);
        assertThrows(SQLException.class, () -> store.transfer(request));
        assertArrayEquals(FIRST, store.load(source, 5).orElseThrow().payload());
        assertTrue(store.load(target, 5).isEmpty());
    }

    @Test
    void runsEmbeddedWorldWithDatabaseClock() throws Exception {
        String url = memoryUrl();
        final var sourceStore = new WorldStore(dataSource(url), "world", 64);
        sourceStore.initialize();
        long deadline = sourceStore.heartbeat("town-worker", 1, LEASE);
        assertTrue(deadline > Duration.ofDays(1).toMillis());
        var source = sourceStore.allocate("town", LEASE).orElseThrow();
        assertTrue(source.expiresAtMillis() <= deadline);
        var destinationStore = new WorldStore(dataSource(url), "world", 64);
        var destination = workerAndZone(destinationStore, "forest-worker", "forest", 1);
        long revision = sourceStore.checkpoint(source, 42, 0, FIRST);
        var request = new TransferRequest(
                UUID.randomUUID(), source, "forest", 42, revision, ARRIVAL);
        var receipt = sourceStore.transfer(request);
        var arrival = destinationStore.arrivals(destination, 0, 1).getFirst();
        assertEquals(receipt.requestId(), arrival.requestId());
        assertTrue(destinationStore.acknowledgeArrival(destination, arrival));
        assertArrayEquals(
                ARRIVAL, destinationStore.restore(destination, 0, 1).getFirst().payload());
        assertTrue(sourceStore.restore(source, 0, 1).isEmpty());
    }

    @Test
    void lostDestinationRecoversArrivalUnderNewAssignment() throws Exception {
        var store = isolatedStore();
        var source = workerAndZone(store, "source-worker", "source", 1);
        var destination = workerAndZone(store, "target-worker", "target", 1);
        store.checkpoint(source, 1, 0, FIRST);
        var request = new TransferRequest(UUID.randomUUID(), source, "target", 1, 1, ARRIVAL);
        final var receipt = store.transfer(request);
        final var arrival = store.arrivals(destination, 0, 1).getFirst();
        now.addAndGet(LEASE.toMillis());
        store.heartbeat("replacement", 1, LEASE);
        var replacement = store.allocate("target", LEASE).orElseThrow();
        assertEquals(destination.epoch() + 1, replacement.epoch());
        assertTrue(store.route("target").isEmpty());
        assertThrows(
                WorldConflictException.class, () -> store.acknowledgeArrival(destination, arrival));
        var recovered = store.arrivals(replacement, 0, 1).getFirst();
        assertEquals(receipt.requestId(), recovered.requestId());
        assertArrayEquals(ARRIVAL, recovered.entity().payload());
        assertTrue(store.acknowledgeArrival(replacement, recovered));
        assertEquals(receipt, store.transfer(request));
        store.setReady(replacement, true);
        assertEquals(replacement, store.route("target").orElseThrow());
    }

    private boolean transferOrReject(String url, ZoneLease source, String target) throws Exception {
        try {
            store(url, "world").transfer(
                    new TransferRequest(UUID.randomUUID(), source, target, 3, 1, ARRIVAL));
            return true;
        } catch (WorldConflictException expected) {
            return false;
        }
    }

    private WorldStore isolatedStore() throws SQLException {
        var result = store(memoryUrl(), "world");
        result.initialize();
        return result;
    }

    private WorldStore store(String url, String world) {
        return new WorldStore(dataSource(url), world, 64, connection -> now.get());
    }
}
