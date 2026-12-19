// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.task;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.jackhuang.hmcl.util.CacheRepository;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// Verifies segmented file downloads and their single-stream fallback.
@NotNullByDefault
final class FileDownloadTaskTest {

    /// Downloads concurrent ranges and verifies the assembled file against its expected checksum.
    @Test
    void downloadsSegmentsAndVerifiesChecksum(@TempDir Path directory) throws Exception {
        byte[] content = randomContent(2 * 1024 * 1024);
        AtomicInteger rangeRequests = new AtomicInteger();
        AtomicInteger maxConcurrentRangeRequests = new AtomicInteger();

        try (TestServer server = new TestServer(content, true, rangeRequests, new AtomicInteger(), maxConcurrentRangeRequests)) {
            TestableFileDownloadTask task = newTask(server.url(), directory.resolve("segmented.jar"), directory, content);
            task.setSegmentedDownloadEnabled(true);
            task.execute();

            assertArrayEquals(content, Files.readAllBytes(task.getPath()));
            assertTrue(rangeRequests.get() > 1, "The server should receive multiple byte-range requests");
            assertTrue(maxConcurrentRangeRequests.get() > 1, "Byte-range requests should overlap");
        }
    }

    /// Falls back to a normal download when the server ignores byte-range requests.
    @Test
    void fallsBackWhenServerIgnoresRanges(@TempDir Path directory) throws Exception {
        byte[] content = randomContent(2 * 1024 * 1024);
        AtomicInteger rangeRequests = new AtomicInteger();
        AtomicInteger fullRequests = new AtomicInteger();

        try (TestServer server = new TestServer(content, false, rangeRequests, fullRequests, new AtomicInteger())) {
            TestableFileDownloadTask task = newTask(server.url(), directory.resolve("fallback.jar"), directory, content);
            task.setSegmentedDownloadEnabled(true);
            task.execute();

            assertArrayEquals(content, Files.readAllBytes(task.getPath()));
            assertTrue(rangeRequests.get() > 0, "The downloader should attempt byte ranges");
            assertTrue(fullRequests.get() > 1, "The downloader should retry as a full-file request");
        }
    }

    /// Creates a deterministic payload for transfer and checksum tests.
    private static byte[] randomContent(int length) {
        byte[] content = new byte[length];
        new Random(42).nextBytes(content);
        return content;
    }

    /// Creates a download task with an isolated remote cache and SHA-256 integrity check.
    private static TestableFileDownloadTask newTask(String url, Path destination, Path cacheDirectory, byte[] content) throws Exception {
        String checksum = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        TestableFileDownloadTask task = new TestableFileDownloadTask(url, destination,
                new FileDownloadTask.IntegrityCheck("SHA-256", checksum));
        CacheRepository cacheRepository = new CacheRepository();
        cacheRepository.changeDirectory(cacheDirectory.resolve("cache"));
        task.setCacheRepository(cacheRepository);
        return task;
    }

    /// Hosts a deterministic HTTP resource with optional support for byte-range requests.
    @NotNullByDefault
    private static final class TestServer implements AutoCloseable {
        /// Local HTTP server that serves the test payload.
        private final HttpServer server;
        /// Request executor used by the local HTTP server.
        private final ExecutorService executor;

        /// Starts a local HTTP server with counters for file requests and range concurrency.
        private TestServer(
                byte[] content,
                boolean supportRanges,
                AtomicInteger rangeRequests,
                AtomicInteger fullRequests,
                AtomicInteger maxConcurrentRangeRequests
        ) throws IOException {
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.executor = Executors.newCachedThreadPool();
            this.server.setExecutor(executor);
            AtomicInteger activeRangeRequests = new AtomicInteger();
            CountDownLatch firstTwoRangeRequests = new CountDownLatch(2);
            this.server.createContext("/artifact", exchange -> respond(
                    exchange, content, supportRanges, rangeRequests, fullRequests,
                    activeRangeRequests, maxConcurrentRangeRequests, firstTwoRangeRequests));
            this.server.start();
        }

        /// Returns the URL of the hosted resource.
        private String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/artifact";
        }

        /// Closes the local server and its request executor.
        @Override
        public void close() {
            server.stop(0);
            executor.shutdownNow();
        }

        /// Writes either a complete response or the requested byte interval.
        private static void respond(
                HttpExchange exchange,
                byte[] content,
                boolean supportRanges,
                AtomicInteger rangeRequests,
                AtomicInteger fullRequests,
                AtomicInteger activeRangeRequests,
                AtomicInteger maxConcurrentRangeRequests,
                CountDownLatch firstTwoRangeRequests
        ) throws IOException {
            try (exchange) {
                exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
                exchange.getResponseHeaders().set("ETag", "\"test-file-v1\"");
                @Nullable String range = exchange.getRequestHeaders().getFirst("Range");
                if (range == null) {
                    fullRequests.incrementAndGet();
                    send(exchange, 200, content, 0, content.length);
                    return;
                }

                rangeRequests.incrementAndGet();
                int active = activeRangeRequests.incrementAndGet();
                maxConcurrentRangeRequests.accumulateAndGet(active, Math::max);
                try {
                    if (!supportRanges) {
                        send(exchange, 200, content, 0, content.length);
                        return;
                    }

                    firstTwoRangeRequests.countDown();
                    try {
                        if (!firstTwoRangeRequests.await(10, TimeUnit.SECONDS))
                            throw new IOException("Range requests did not overlap");
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted while waiting for concurrent ranges", e);
                    }

                    String[] bounds = range.substring("bytes=".length()).split("-", 2);
                    int start = Integer.parseInt(bounds[0]);
                    int end = Integer.parseInt(bounds[1]);
                    if (start < 0 || end < start || end >= content.length) {
                        exchange.getResponseHeaders().set("Content-Range", "bytes */" + content.length);
                        exchange.sendResponseHeaders(416, -1);
                        return;
                    }

                    exchange.getResponseHeaders().set("Content-Range",
                            "bytes " + start + "-" + end + "/" + content.length);
                    send(exchange, 206, content, start, end - start + 1);
                } finally {
                    activeRangeRequests.decrementAndGet();
                }
            }
        }

        /// Sends a fixed-length response body from the specified payload interval.
        private static void send(HttpExchange exchange, int status, byte[] content, int offset, int length) throws IOException {
            exchange.sendResponseHeaders(status, length);
            exchange.getResponseBody().write(content, offset, length);
        }
    }

    /// Runs download progress updates without requiring a JavaFX application thread.
    @NotNullByDefault
    private static final class TestableFileDownloadTask extends FileDownloadTask {
        /// Creates a task whose JavaFX progress notifications are suppressed for unit tests.
        private TestableFileDownloadTask(String url, Path destination, IntegrityCheck integrityCheck) {
            super(url, destination, integrityCheck);
        }

        /// Leaves progress unmodified because this test does not initialize JavaFX.
        @Override
        protected void updateProgress(long count, long total) {
        }

        /// Leaves progress unmodified because this test does not initialize JavaFX.
        @Override
        protected void updateProgress(double progress) {
        }
    }
}
