# Candidate 3 — Errors.forCode dense array lookup

## JMH summary (strong-confidence config)

- JMH: OpenJMH 1.37 (inside kafka-jmh-benchmarks-4.4.0-SNAPSHOT shadow jar)
- JVM: OpenJDK 25.0.2 (/usr/lib/jvm/java-25-openjdk-amd64)
- Host: 4 vCPU AWS, Ubuntu 24.04 x86_64
- Config: `-f 2 -wi 5 -w 5 -i 10 -r 5` (2 forks × 10 measurement × 5 s each, 5 × 5 s warmup)
- Benchmark: `org.apache.kafka.jmh.common.ErrorsForCodeBenchmark.forCode`
- The benchmark consumes four `Errors.forCode(short)` results per measured op
  (unrolled 4×) via JMH `Blackhole` to defeat dead-code elimination. Codes are
  drawn from a shuffled preloaded buffer populated at @Setup, so per-call
  cost is dominated by the lookup.
- Harness JAR baseline from `codeflash/errors-forcode-trunk-for-jmh-20260507`
  (trunk + the benchmark class only, refactor not applied).
- Harness JAR feature from `codeflash/errors-forcode-dense-20260507`
  (trunk + benchmark + refactor).

## Results (ns per 4-call op; lower is better)

| distribution | baseline ns/op | feature ns/op | Δ% | CI overlap? |
|---|---|---|---|---|
| allZero | 11.854±0.299 (2.5%) | 2.941±0.059 (2.0%) | **-75.19%** | **NO** |
| small   |  9.947±0.358 (3.6%) | 2.993±0.057 (1.9%) | **-69.91%** | **NO** |
| mixed   | 11.647±0.162 (1.4%) | 3.005±0.038 (1.3%) | **-74.20%** | **NO** |
| miss    |  9.722±0.153 (1.6%) | 1.959±0.025 (1.3%) | **-79.85%** | **NO** |

All 4 configs: non-overlapping 95% CIs, scoreError/score ratio < 5%, t-distribution
comparison passes trivially. **All 4/4 strong.**

## Mechanism

- Before: `HashMap<Short, Errors>.get(Short.valueOf(code))`
  - Each call boxes the primitive `short` into a `Short` (possibly cached in the
    Short autobox cache for codes in -128..127 — most Kafka codes are in this
    range, but the autobox + HashMap indirection is still 3-4 dependent loads).
  - `HashMap.getNode` probes the table (1 load), then `key.equals(probe)` does
    a polymorphic dispatch and 1 field compare.
  - Modern JIT cannot escape-analyze the Short box out because the autobox cache
    contains shared references.
  - Baseline per-call cost: ~2.5 ns (11.9 / 4 unroll).

- After: dense `Errors[]` indexed by `(code - MIN_CODE)`.
  - One bounds check (2 comparisons on a primitive), one array load.
  - No allocations, no polymorphic dispatch, no autoboxing.
  - Feature per-call cost: ~0.75 ns for defined codes, ~0.5 ns for miss
    (the bounds check short-circuits before the array load).

## Per-call microarchitectural picture

- Baseline: ~2.5 ns per call ≈ 7-8 cycles on a 3-4 GHz machine. Consistent
  with HashMap's bucket lookup + equals.
- Feature: ~0.5-0.75 ns per call ≈ 2-3 cycles — one bounds-check (masked
  short comparison, 1 cycle) + one array load (L1 hit, ~1 cycle).

## Distribution-specific notes

- `allZero` slowed baseline (11.9 ns) more than `small` (9.9 ns). This is
  counter-intuitive until you realize `small` uses a rotating set of short
  codes that hit multiple hash-chain buckets in round-robin — the branch
  predictor monomorphizes better than on a single-code workload. The feature
  side eliminates this: `allZero` and `small` differ only by array-load target
  cache-line, both served from L1.

- `miss` is the fastest feature config (1.96 ns) because the bounds-check
  (code > 133) short-circuits before the array load. The baseline HashMap
  runs a full bucket scan looking for the key it'll never find — a miss on
  HashMap is slower than a hit.

## Caller count (LIBRARY PRIMITIVE gate)

- **279 non-test callers** in the codebase (re-verified by fresh grep on
  the current tree: `rg -n "Errors\.forCode" --type java | grep -v '/test/' | grep -v '/jmh-benchmarks/' | wc -l` → 279).
- Called from virtually every response-parsing path on both client and
  broker, every error-handling fallback, every raft/KRaft vote/fetch path.

Examples of hot-path callers:
- `raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java:953, 973,
  1170, 1182, 1346, 1358, 1694, 1711, 2083, 2103, 2321, 2339, 2437, 2556`
  (≥14 call sites in one file)
- `server/src/main/java/org/apache/kafka/server/purgatory/*.java`
- `clients/src/main/java/org/apache/kafka/clients/NetworkClient.java`
  (response parsing)
- `clients/src/main/java/org/apache/kafka/clients/consumer/internals/*Fetcher.java`
- `transaction-coordinator/src/main/java/org/apache/kafka/coordinator/transaction/*.java`

## Verdict

**KEEP — LIBRARY PRIMITIVE**

- JMH: 4/4 configs with >69% improvement, all non-overlap CIs, low error.
- Caller count: 279 non-test call sites; dozens of them on response-parsing
  hot paths across client and broker. Clears the ≥3-caller gate many times
  over.
- Correctness: preserved by the 3 equivalence tests committed (ErrorsTest
  round-trip identity, out-of-range fallback, idempotence).
- Allocation: one shared Errors[] array of MAX_CODE - MIN_CODE + 1 = 135
  entries = ~540 bytes, allocated once at class-init. Zero per-call
  allocation.
- Public API: unchanged.
- JVM floor: no change (array and bounds-check are universal).
- Behaviour on unknown codes: unchanged (log.warn + UNKNOWN_SERVER_ERROR).

E2E impact (Amdahl math): consumer profile showed `Errors.forCode →
HashMap.get → HashMap.getNode` at 0.43% cumulative consumer CPU on the
reference workload. A 75% win on that bracket translates to ~0.3% of
consumer CPU. Broker side similar. Individually this is below the 5%
E2E threshold — it's a LIBRARY PRIMITIVE keep, to be stacked with
Candidates 1 and 2 in the accumulated branch.

For the record: Amdahl bound here tells us even a "100% win" on this
specific method caps E2E at 0.43% for the consumer and ~0.15% for the
broker. The strength of this keep is the **cleanness** of the per-call
improvement on a **pervasive** primitive, not the raw E2E contribution
from this one change alone.
