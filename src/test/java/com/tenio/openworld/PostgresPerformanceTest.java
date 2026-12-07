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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Measures checkpoint and durable handoff costs with concurrent PostgreSQL clients.
 */
@Tag("postgresql")
@EnabledIfEnvironmentVariable(named = "TENIO_TEST_POSTGRES_URL", matches = "jdbc:postgresql:.*")
@EnabledIfEnvironmentVariable(named = "TENIO_TEST_POSTGRES_BENCHMARK", matches = "true")
class PostgresPerformanceTest {

    private static final int WARMUP = 25;
    private static final int SAMPLES = 100;
    private static final Duration LEASE = Duration.ofMinutes(2);
    private static final byte[] PAYLOAD = new byte[1024];

    private static void measure(int clients) throws Exception {
        var store = new WorldStore(
                PostgresHandoffTest.postgres(), "bench-" + UUID.randomUUID(), PAYLOAD.length);
        store.initialize();
        store.heartbeat("worker", clients * 2, LEASE);
        var checkpoints = new long[clients * SAMPLES];
        var handoffs = new long[clients * SAMPLES];
        var ready = new CountDownLatch(clients);
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(clients)) {
            var tasks = new ArrayList<Future<Void>>(clients);
            try {
                for (int client = 0; client < clients; client++) {
                    int index = client;
                    var source = store.allocate("source-" + index, LEASE).orElseThrow();
                    var target = store.allocate("target-" + index, LEASE).orElseThrow();
                    store.setReady(source, true);
                    store.setReady(target, true);
                    tasks.add(executor.submit(
                            () -> {
                                ready.countDown();
                                start.await();
                                runClient(store, source, target, index, checkpoints, handoffs);
                                return null;
                            })
                    );
                }
                ready.await();
            } finally {
                start.countDown();
            }
            for (var task : tasks) {
                task.get();
            }
        }
        printResults("checkpoint", clients, checkpoints);
        printResults("handoff", clients, handoffs);
    }

    private static void runClient(
            WorldStore store,
            ZoneLease source,
            ZoneLease target,
            int index,
            long[] checkpoints,
            long[] handoffs)
            throws Exception {
        long entityId = (long) index + 1;
        long revision = store.checkpoint(source, entityId, 0, PAYLOAD);
        for (int sample = -WARMUP; sample < SAMPLES; sample++) {
            long start = System.nanoTime();
            revision = store.checkpoint(source, entityId, revision, PAYLOAD);
            long checkpointTime = System.nanoTime() - start;
            var request = new TransferRequest(
                    UUID.randomUUID(), source, target.zoneId(), entityId, revision, PAYLOAD);
            long transferStart = System.nanoTime();
            var receipt = store.transfer(request);
            var arrival = store.arrivals(target, 0, 1).getFirst();
            boolean acknowledged = store.acknowledgeArrival(target, arrival);
            long handoffTime = System.nanoTime() - transferStart;
            assertTrue(acknowledged);
            assertEquals(receipt.requestId(), arrival.requestId());
            assertEquals(revision + 1, receipt.revision());
            revision = receipt.revision();
            if (sample >= 0) {
                checkpoints[index * SAMPLES + sample] = checkpointTime;
                handoffs[index * SAMPLES + sample] = handoffTime;
            }
            var previous = source;
            source = target;
            target = previous;
        }
    }

    private static void printResults(String operation, int clients, long[] samples) {
        Arrays.sort(samples);
        System.out.printf(
                Locale.ROOT,
                "%s clients=%d samples=%d p50=%.3fms p95=%.3fms p99=%.3fms%n",
                operation,
                clients,
                samples.length,
                percentile(samples, 0.50),
                percentile(samples, 0.95),
                percentile(samples, 0.99)
        );
    }

    private static double percentile(long[] samples, double quantile) {
        int index = (int) Math.ceil(samples.length * quantile) - 1;
        return samples[index] / 1_000_000.0;
    }

    @Test
    @Timeout(60)
    void measuresOneAndFourClients() throws Exception {
        measure(1);
        measure(4);
    }
}
