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

package org.apache.kafka.jmh.record;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.internal.Record;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.concurrent.TimeUnit;

/**
 * Measures {@link RecordHeaders} construction cost on the hot path hit
 * by every consumed Kafka record via
 * {@link org.apache.kafka.clients.consumer.internals.CompletedFetch#parseRecord}
 * (and its share-consumer twin). In the common case the producer attaches
 * no headers, in which case {@link Record#EMPTY_HEADERS} is passed.
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class RecordHeadersBenchmark {

    private Header[] emptyHeaders;
    private Header[] singleHeader;
    private Header[] threeHeaders;

    @Setup(Level.Trial)
    public void setup() {
        emptyHeaders = Record.EMPTY_HEADERS;
        singleHeader = new Header[] {new RecordHeader("h0", new byte[] {1, 2, 3})};
        threeHeaders = new Header[] {
            new RecordHeader("h0", new byte[] {1, 2, 3}),
            new RecordHeader("h1", new byte[] {4, 5, 6, 7, 8}),
            new RecordHeader("h2", new byte[] {9}),
        };
    }

    @Benchmark
    public RecordHeaders emptyArray() {
        return new RecordHeaders(emptyHeaders);
    }

    @Benchmark
    public RecordHeaders nullArray() {
        return new RecordHeaders((Header[]) null);
    }

    @Benchmark
    public RecordHeaders singleElement() {
        return new RecordHeaders(singleHeader);
    }

    @Benchmark
    public RecordHeaders threeElements() {
        return new RecordHeaders(threeHeaders);
    }

    /** Include a Blackhole-consumed variant to defeat any DCE of empty constructor. */
    @Benchmark
    public void emptyArrayConsumed(Blackhole bh) {
        bh.consume(new RecordHeaders(emptyHeaders));
    }
}
