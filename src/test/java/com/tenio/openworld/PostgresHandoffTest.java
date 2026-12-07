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
import org.junit.jupiter.api.io.TempDir;

import javax.sql.DataSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises destination import in another JVM using a shared PostgreSQL database.
 */
@Tag("postgresql")
@EnabledIfEnvironmentVariable(named = "TENIO_TEST_POSTGRES_URL", matches = "jdbc:postgresql:.*")
class PostgresHandoffTest {

    private static final Duration LEASE = Duration.ofMinutes(2);
    private static final byte[] PAYLOAD = {7, 42};

    @TempDir
    Path temporaryDirectory;

    static DataSource postgres() throws ReflectiveOperationException {
        var type = Class.forName("org.postgresql.ds.PGSimpleDataSource");
        var source = type.getConstructor().newInstance();
        type.getMethod("setURL", String.class)
                .invoke(source, System.getenv("TENIO_TEST_POSTGRES_URL"));
        var user = System.getenv("TENIO_TEST_POSTGRES_USER");
        if (user != null) {
            type.getMethod("setUser", String.class).invoke(source, user);
        }
        var password = System.getenv("TENIO_TEST_POSTGRES_PASSWORD");
        if (password != null) {
            type.getMethod("setPassword", String.class).invoke(source, password);
        }
        return (DataSource) source;
    }

    @Test
    @Timeout(30)
    void commitsAndImportsAcrossProcesses() throws Exception {
        String worldId = "test-" + UUID.randomUUID();
        var store = new WorldStore(postgres(), worldId, 1024);
        store.initialize();
        store.heartbeat("source", 1, LEASE);
        var source = store.allocate("town", LEASE).orElseThrow();
        store.setReady(source, true);
        store.heartbeat("destination", 1, LEASE);
        var destination = store.allocate("forest", LEASE).orElseThrow();
        store.setReady(destination, true);
        assertEquals(1, store.checkpoint(source, 87, 0, new byte[]{3}));

        var request = new TransferRequest(UUID.randomUUID(), source, "forest", 87, 1, PAYLOAD);
        assertEquals(2, store.transfer(request).revision());
        assertEquals("forest", store.owner(87).orElseThrow());
        assertThrows(WorldConflictException.class, () -> store.checkpoint(source, 87, 1, PAYLOAD));
        var output = temporaryDirectory.resolve("destination.log");
        var child =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        Destination.class.getName(),
                        worldId,
                        request.requestId().toString())
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile())
                        .start();
        try {
            assertTrue(child.waitFor(15, TimeUnit.SECONDS), "Destination process did not exit");
            assertEquals(0, child.exitValue(), Files.readString(output));
        } finally {
            child.destroyForcibly();
        }
        assertTrue(store.arrivals(destination, 0, 10).isEmpty());
        assertFalse(store.load(source, 87).isPresent());
        assertArrayEquals(PAYLOAD, store.load(destination, 87).orElseThrow().payload());
        assertEquals(2, store.transfer(request).revision());
    }

    /**
     * Destination process entry point used by the PostgreSQL integration test.
     */
    public static final class Destination {

        private Destination() {
        }

        /**
         * Imports and acknowledges the arrival on a separate JDBC connection and JVM.
         *
         * @param args world namespace and transfer ID
         * @throws Exception if the simulated destination fails to import
         */
        public static void main(String[] args) throws Exception {
            var store = new WorldStore(postgres(), args[0], 1024);
            var lease = store.assignments("destination", "", 1).getFirst();
            var arrival = store.arrivals(lease, 0, 1).getFirst();
            assertEquals(UUID.fromString(args[1]), arrival.requestId());
            assertArrayEquals(PAYLOAD, arrival.entity().payload());
            assertTrue(store.acknowledgeArrival(lease, arrival));
        }
    }
}
