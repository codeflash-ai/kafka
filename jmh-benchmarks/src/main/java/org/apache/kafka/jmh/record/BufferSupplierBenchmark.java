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

import org.apache.kafka.common.utils.internals.BufferSupplier;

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
import java.util.concurrent.TimeUnit;

/**
 * Measures the steady-state get/release cycle of {@link BufferSupplier}
 * for the single-size in-flight pattern used by the consumer fetch path.
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class BufferSupplierBenchmark {

    // Representative sizes: 64 KB is the LZ4 block (see Compression.lz4),
    // 16 KB is the zstd path, 4 KB is a small variant for sensitivity.
    @Param({"4096", "16384", "65536"})
    private int size;

    private BufferSupplier supplier;

    @Setup(Level.Trial)
    public void setup() {
        supplier = BufferSupplier.create();
        // prime the cache
        supplier.release(supplier.get(size));
    }

    @Benchmark
    public void getAndRelease(Blackhole bh) {
        ByteBuffer buf = supplier.get(size);
        bh.consume(buf);
        supplier.release(buf);
    }

    /** Two-in-flight pattern: stresses the HashMap fallback path. */
    @Benchmark
    public void twoInFlight(Blackhole bh) {
        ByteBuffer a = supplier.get(size);
        ByteBuffer b = supplier.get(size);
        bh.consume(a);
        bh.consume(b);
        supplier.release(a);
        supplier.release(b);
    }
}
