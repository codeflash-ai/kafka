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

package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Drives {@link CompletedFetch#fetchRecords} directly over a pre-populated
 * in-memory record batch. Measures the per-record decode loop — the hot
 * path on every consumer poll().
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class CompletedFetchBenchmark {

    private static final String TOPIC = "t";
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);

    @Param({"100", "1000"})
    private int recordsPerBatch;

    @Param({"128"})
    private int recordSize;

    @Param({"NONE", "LZ4"})
    private String compression;

    @Param({"true", "false"})
    private boolean leaderEpochPresent;

    private byte[] recordsBytes;
    private FetchConfig fetchConfig;
    private LogContext logContext;
    private SubscriptionState subscriptions;
    private Metrics metrics;
    private FetchMetricsManager metricsManager;
    private FetchMetricsAggregator aggregator;
    private BufferSupplier bufferSupplier;
    private Deserializers<byte[], byte[]> deserializers;

    @Setup(Level.Trial)
    public void setUp() {
        Compression comp = switch (compression) {
            case "NONE" -> Compression.NONE;
            case "LZ4" -> Compression.lz4().build();
            default -> throw new IllegalArgumentException(compression);
        };
        int leaderEpoch = leaderEpochPresent ? 7 : RecordBatch.NO_PARTITION_LEADER_EPOCH;
        recordsBytes = buildRecords(recordsPerBatch, recordSize, comp, leaderEpoch);

        fetchConfig = new FetchConfig(
            ConsumerConfig.DEFAULT_FETCH_MIN_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_WAIT_MS,
            ConsumerConfig.DEFAULT_MAX_PARTITION_FETCH_BYTES,
            ConsumerConfig.DEFAULT_MAX_POLL_RECORDS,
            false,
            ConsumerConfig.DEFAULT_CLIENT_RACK,
            IsolationLevel.READ_UNCOMMITTED
        );

        // Expensive infrastructure built once per trial, reused across invocations.
        // The per-record hot path we measure is in fetchRecords, not in this setup.
        logContext = new LogContext();
        subscriptions = new SubscriptionState(logContext, AutoOffsetResetStrategy.NONE);
        metrics = new Metrics();
        metricsManager = new FetchMetricsManager(metrics, new FetchMetricsRegistry());
        aggregator = new FetchMetricsAggregator(metricsManager, Collections.singleton(TP));
        bufferSupplier = BufferSupplier.create();
        deserializers = new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);
    }

    private byte[] buildRecords(int count, int valueSize, Compression comp, int leaderEpoch) {
        // Dynamic (randomized) payloads to avoid constant folding.
        Random rng = new Random(42);
        byte[] key = new byte[16];
        rng.nextBytes(key);

        int bufferCapacity = Math.max(64 * 1024, count * (valueSize + 64));
        ByteBuffer buffer = ByteBuffer.allocate(bufferCapacity);
        try (MemoryRecordsBuilder builder = MemoryRecords.builder(
                buffer,
                RecordBatch.CURRENT_MAGIC_VALUE,
                comp,
                TimestampType.CREATE_TIME,
                0L,
                System.currentTimeMillis(),
                RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH,
                RecordBatch.NO_SEQUENCE,
                false,
                leaderEpoch)) {
            for (int i = 0; i < count; i++) {
                byte[] value = new byte[valueSize];
                rng.nextBytes(value);
                builder.append(0L, key, value);
            }
            Records records = builder.build();
            ByteBuffer finalBuf = ((MemoryRecords) records).buffer().duplicate();
            finalBuf.position(0);
            byte[] bytes = new byte[finalBuf.remaining()];
            finalBuf.get(bytes);
            return bytes;
        }
    }

    private CompletedFetch freshCompletedFetch() {
        MemoryRecords records = MemoryRecords.readableRecords(ByteBuffer.wrap(recordsBytes));
        FetchResponseData.PartitionData partitionData =
            new FetchResponseData.PartitionData().setRecords(records);
        return new CompletedFetch(
            logContext.logger(CompletedFetch.class),
            subscriptions,
            bufferSupplier,
            TP,
            partitionData,
            aggregator,
            0L);
    }

    @Benchmark
    public void fetchRecords(Blackhole bh) {
        CompletedFetch cf = freshCompletedFetch();
        List<ConsumerRecord<byte[], byte[]>> records =
            cf.fetchRecords(fetchConfig, deserializers, recordsPerBatch);
        bh.consume(records);
        // Consume every leaderEpoch so the JIT cannot drop the Optional.of
        // computation. This is the field whose allocation we are targeting.
        for (int i = 0, n = records.size(); i < n; i++) {
            bh.consume(records.get(i).leaderEpoch());
        }
    }
}
