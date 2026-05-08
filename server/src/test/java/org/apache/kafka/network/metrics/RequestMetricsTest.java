/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.network.metrics;

import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;

import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.MetricName;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RequestMetricsTest {

    private static final String REQUEST_NAME = "FetchTestProbe";

    private RequestMetrics metrics;

    @BeforeEach
    void setUp() {
        // Pre-clean in case a previous test leaked MBeans for this request name.
        removeYammerMetricsForRequest(REQUEST_NAME);
        metrics = new RequestMetrics(REQUEST_NAME);
    }

    @AfterEach
    void tearDown() {
        metrics.removeMetrics();
        removeYammerMetricsForRequest(REQUEST_NAME);
    }

    private static void removeYammerMetricsForRequest(String request) {
        var registry = KafkaYammerMetrics.defaultRegistry();
        for (MetricName name : registry.allMetrics().keySet()) {
            String mbean = name.getMBeanName();
            if (mbean != null && mbean.contains("request=" + request)) {
                registry.removeMetric(name);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<Errors, ?> errorMetersOf(RequestMetrics m) throws Exception {
        Field f = RequestMetrics.class.getDeclaredField("errorMeters");
        f.setAccessible(true);
        return (Map<Errors, ?>) f.get(m);
    }

    @Test
    void errorMetersMapIsEmptyBeforeFirstMark() throws Exception {
        // The fix replaces an eager 135-entry pre-population with lazy
        // construction on first mark. Pre-fix this would have been 135.
        assertEquals(0, errorMetersOf(metrics).size(),
                "errorMeters should be empty at construction; only populated lazily on first markErrorMeter call");
    }

    @Test
    void markErrorMeterLazilyRegistersEntry() throws Exception {
        metrics.markErrorMeter(Errors.NONE, 1);
        assertEquals(1, errorMetersOf(metrics).size(),
                "markErrorMeter should register exactly one entry for the target Errors value");
        assertTrue(errorMetersOf(metrics).containsKey(Errors.NONE));
    }

    @Test
    void repeatedMarkErrorMeterIsIdempotentOnMap() throws Exception {
        metrics.markErrorMeter(Errors.NONE, 1);
        Object firstEntry = errorMetersOf(metrics).get(Errors.NONE);
        assertNotNull(firstEntry);
        metrics.markErrorMeter(Errors.NONE, 3);
        metrics.markErrorMeter(Errors.NONE, 7);
        assertEquals(1, errorMetersOf(metrics).size(),
                "Repeated marks must not add duplicate entries to the errorMeters map");
        assertSame(firstEntry, errorMetersOf(metrics).get(Errors.NONE),
                "Repeated marks must reuse the same ErrorMeter instance");
    }

    @Test
    void distinctErrorsProduceDistinctEntries() throws Exception {
        metrics.markErrorMeter(Errors.NONE, 1);
        metrics.markErrorMeter(Errors.UNKNOWN_SERVER_ERROR, 1);
        metrics.markErrorMeter(Errors.INVALID_REQUEST, 1);
        assertEquals(3, errorMetersOf(metrics).size());
    }

    @Test
    void concurrentMarkErrorMeterProducesSingleEntry() throws Exception {
        int threads = 32;
        int iterationsPerThread = 1000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicInteger failures = new AtomicInteger();
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < iterationsPerThread; i++) {
                            metrics.markErrorMeter(Errors.NONE, 1);
                        }
                    } catch (Throwable th) {
                        failures.incrementAndGet();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS), "Threads did not finish in time");
            assertEquals(0, failures.get(), "No thread should have thrown");
        } finally {
            pool.shutdownNow();
        }
        assertEquals(1, errorMetersOf(metrics).size(),
                "computeIfAbsent must produce exactly one ErrorMeter under heavy contention");
    }

    @Test
    void mBeanRegisteredWithExpectedObjectName() {
        metrics.markErrorMeter(Errors.NONE, 1);
        String expectedSuffix =
                ":type=RequestMetrics,name=ErrorsPerSec,request=" + REQUEST_NAME + ",error=NONE";
        var registry = KafkaYammerMetrics.defaultRegistry();
        boolean found = false;
        for (Map.Entry<MetricName, ?> e : registry.allMetrics().entrySet()) {
            String mbean = e.getKey().getMBeanName();
            if (mbean != null && mbean.endsWith(expectedSuffix)) {
                assertTrue(e.getValue() instanceof Meter,
                        "Expected Meter, got " + e.getValue().getClass());
                found = true;
                break;
            }
        }
        assertTrue(found,
                "Expected MBean with suffix " + expectedSuffix + " not found. "
                        + "Tag insertion order (request, error) must be preserved");
    }

    @Test
    void removeMetricsClearsErrorMeters() throws Exception {
        metrics.markErrorMeter(Errors.NONE, 1);
        metrics.markErrorMeter(Errors.INVALID_REQUEST, 1);
        assertEquals(2, errorMetersOf(metrics).size());
        metrics.removeMetrics();
        assertEquals(0, errorMetersOf(metrics).size(),
                "removeMetrics must clear all lazily-registered ErrorMeters");

        // MBeans for the request should no longer be in the registry
        var registry = KafkaYammerMetrics.defaultRegistry();
        long leftover = registry.allMetrics().keySet().stream()
                .filter(n -> {
                    String m = n.getMBeanName();
                    return m != null && m.contains("request=" + REQUEST_NAME);
                })
                .count();
        assertEquals(0, leftover,
                "removeMetrics must unregister all Yammer MBeans for this request");
    }
}
