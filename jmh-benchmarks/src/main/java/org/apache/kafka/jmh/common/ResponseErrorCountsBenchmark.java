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

package org.apache.kafka.jmh.common;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.record.internal.RecordBatch;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks {@link ProduceResponse#errorCounts()} and {@link FetchResponse#errorCounts()}
 * allocation rate / wall time.
 *
 * <p>These methods are called once per response on the broker's request-handler thread
 * (see {@code RequestChannel.sendResponse} → {@code updateErrorMetrics}). In steady-state
 * workloads with zero errors they return a single-entry map.</p>
 *
 * <p>This benchmark is the type-C regression guard (per
 * kafka-plugin {@code regression-guard-types.md}) for an allocation-rate
 * reduction on this path. Use {@code -prof gc} to get allocation-per-op
 * numbers. The feature-side result must show strictly lower allocation
 * with non-overlapping confidence intervals.</p>
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 5)
@Measurement(iterations = 10, time = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class ResponseErrorCountsBenchmark {

    @Param({"1", "16", "128"})
    private int numPartitions;

    private ProduceResponse produceResponse;
    private FetchResponse fetchResponse;
    // For the deprecated ProduceResponse(Map, int, List<Node>) constructor path which
    // the broker hot-path uses (KafkaApis.scala:528). recordErrors is empty in the
    // happy steady-state case this benchmark covers.
    private Map<TopicIdPartition, ProduceResponse.PartitionResponse> partitionResponseMap;

    @Setup
    public void setup() {
        // Construct a ProduceResponse with N partitions each returning NONE.
        // This is the 99.9% steady-state case on a healthy broker.
        ProduceResponseData produceData = new ProduceResponseData();
        ProduceResponseData.TopicProduceResponseCollection topics =
                new ProduceResponseData.TopicProduceResponseCollection();
        ProduceResponseData.TopicProduceResponse topic = new ProduceResponseData.TopicProduceResponse()
                .setName("benchmark")
                .setTopicId(Uuid.randomUuid());
        for (int i = 0; i < numPartitions; i++) {
            topic.partitionResponses().add(new ProduceResponseData.PartitionProduceResponse()
                    .setIndex(i)
                    .setErrorCode(Errors.NONE.code())
                    .setBaseOffset(0L)
                    .setLogAppendTimeMs(-1L)
                    .setLogStartOffset(0L));
        }
        topics.add(topic);
        produceData.setResponses(topics);
        produceResponse = new ProduceResponse(produceData);

        // Construct a FetchResponse with N partitions each returning NONE.
        FetchResponseData fetchData = new FetchResponseData()
                .setErrorCode(Errors.NONE.code());
        FetchResponseData.FetchableTopicResponse fetchTopic = new FetchResponseData.FetchableTopicResponse()
                .setTopic("benchmark")
                .setTopicId(Uuid.randomUuid());
        for (int i = 0; i < numPartitions; i++) {
            fetchTopic.partitions().add(new FetchResponseData.PartitionData()
                    .setPartitionIndex(i)
                    .setErrorCode(Errors.NONE.code()));
        }
        fetchData.responses().add(fetchTopic);
        fetchResponse = FetchResponse.of(fetchData);

        // Construct the partition-response Map used by the deprecated
        // ProduceResponse(Map, int, List<Node>) constructor — this is what
        // KafkaApis.sendResponseCallback passes on the broker hot path.
        partitionResponseMap = new HashMap<>(numPartitions);
        Uuid topicId = Uuid.randomUuid();
        for (int i = 0; i < numPartitions; i++) {
            partitionResponseMap.put(
                new TopicIdPartition(topicId, i, "benchmark"),
                new ProduceResponse.PartitionResponse(
                    Errors.NONE,
                    0L,
                    RecordBatch.NO_TIMESTAMP,
                    0L,
                    List.of(),   // empty recordErrors — 99.9% steady-state case
                    null
                )
            );
        }
    }

    @Benchmark
    public Map<Errors, Integer> produceErrorCounts() {
        return produceResponse.errorCounts();
    }

    @Benchmark
    public Map<Errors, Integer> fetchErrorCounts() {
        return fetchResponse.errorCounts();
    }

    /**
     * Benchmarks construction of a ProduceResponse via the deprecated
     * Map-based constructor, which is the path exercised on the broker
     * hot path (KafkaApis.sendResponseCallback). Steady-state recordErrors
     * are empty, which was the case this benchmark covers.
     */
    @SuppressWarnings("deprecation")
    @Benchmark
    public AbstractResponse constructProduceResponse() {
        return new ProduceResponse(partitionResponseMap, 0, List.of());
    }

    public static void main(String[] args) throws RunnerException {
        new Runner(new OptionsBuilder().include(ResponseErrorCountsBenchmark.class.getSimpleName()).build()).run();
    }
}
