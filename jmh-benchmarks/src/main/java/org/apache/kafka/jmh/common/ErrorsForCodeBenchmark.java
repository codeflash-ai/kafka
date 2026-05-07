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

import org.apache.kafka.common.protocol.Errors;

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
import org.openjdk.jmh.infra.Blackhole;

import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Microbenchmark driving Errors.forCode(short) across code distributions
 * that approximate real-world response parsing:
 *
 *   allZero — every call is NONE (code 0). This is the common case on a
 *             healthy cluster and exercises the JIT's ability to
 *             constant-fold / monomorphize the branch.
 *
 *   small   — codes chosen uniformly at random from Errors.values(); the
 *             per-call lookup must actually cross the map/array.
 *
 *   mixed   — 80% NONE, 10% UNKNOWN_SERVER_ERROR (-1), 10% a random other
 *             code. Reflects the biased distribution of real brokers
 *             where NONE dominates but the fallback path also matters.
 *
 *   miss    — every call uses a code outside the defined range, forcing
 *             the fallback/log path. Measures the worst-case branch.
 *
 * A shuffled buffer of size PRE_SIZE is populated at @Setup so the
 * per-call cost is dominated by the lookup itself, not by the code-
 * generation inside the benchmark loop. Blackhole consumption prevents
 * dead-code elimination.
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class ErrorsForCodeBenchmark {

    private static final int PRE_SIZE = 4096;

    @Param({"allZero", "small", "mixed", "miss"})
    public String distribution;

    private short[] codes;
    private int idx;

    @Setup
    public void setup() {
        Random rnd = new Random(0xC0DEC0DEL);
        codes = new short[PRE_SIZE];
        Errors[] all = Errors.values();

        switch (distribution) {
            case "allZero":
                // every slot is NONE
                for (int i = 0; i < PRE_SIZE; i++) codes[i] = 0;
                break;
            case "small":
                for (int i = 0; i < PRE_SIZE; i++)
                    codes[i] = all[rnd.nextInt(all.length)].code();
                break;
            case "mixed":
                for (int i = 0; i < PRE_SIZE; i++) {
                    int r = rnd.nextInt(100);
                    if (r < 80) codes[i] = 0;                     // NONE
                    else if (r < 90) codes[i] = -1;               // UNKNOWN_SERVER_ERROR
                    else codes[i] = all[rnd.nextInt(all.length)].code();
                }
                break;
            case "miss":
                // codes outside the defined Errors range -> fallback path
                for (int i = 0; i < PRE_SIZE; i++) {
                    // +200 keeps us clear of the current ~133 max
                    codes[i] = (short) (200 + rnd.nextInt(500));
                }
                break;
            default:
                throw new IllegalArgumentException("unknown distribution: " + distribution);
        }
        idx = 0;
    }

    @Benchmark
    public void forCode(Blackhole bh) {
        // Unrolled x4 so the loop overhead doesn't dominate the
        // per-call cost on the JIT-compiled path.
        short[] c = codes;
        int i = idx;
        int m = c.length;
        bh.consume(Errors.forCode(c[i & (m - 1)]));
        bh.consume(Errors.forCode(c[(i + 1) & (m - 1)]));
        bh.consume(Errors.forCode(c[(i + 2) & (m - 1)]));
        bh.consume(Errors.forCode(c[(i + 3) & (m - 1)]));
        idx = (i + 4) & (m - 1);
    }
}
