# E2E evidence — Candidate 3 (Errors.forCode) cherry-picked on accumulated branch

## Workload

- Single-box KRaft broker (4 vCPU, 15 GB RAM), Xms=Xmx=1g, G1GC default.
- Topic per run: fresh, 8 partitions, RF 1.
- Producer: 5M × 1024 B records, acks=1, linger.ms=5, batch.size=65536,
  compression.type=lz4, buffer.memory=134 MiB, throughput=-1 (saturating).
- Consumer: 5M messages, default props, single consumer thread.
- One 500 k warm-up producer run per broker start before the measurement.
- Interleaved A-B-A-B-A-B-A-B-A-B (N=5 per side).
- Fresh broker per run (KRaft log format each time).
- 3-run trunk warmup ran before N=5 measurements to warm OS page cache.
- Broker + producer + consumer on same host (CPU-contended).

## Protocol

```
for i in 1..5:
  run trunk (swap jars to clients-trunk.jar + core-trunk.jar)
  run feature (swap jars to clients-feature.jar + core-feature.jar)
```

Jars are swapped between runs via `cp -f` into `kafka/clients/build/libs/`
and `kafka/core/build/libs/`. Identity verified:
- `baseline/clients-trunk.jar` Errors.class size: 39,804 bytes
- `feature/clients-feature.jar` Errors.class size: 40,021 bytes
- Delta: +217 bytes (the added MIN_CODE / MAX_CODE / CODE_TO_ERROR_ARR
  fields + rewritten forCode method).

## Results

Half-widths below use t=2.776 (95% CI, df=4 for N=5) as required by the
session rules. Values are recomputed directly from the raw records/sec
per-run txt files listed under "Raw data" below.

### Producer throughput (records/sec sent, 5M record run)

| side | N | mean | 95% CI (t=2.776, df=4) | half-width % |
|---|---|---|---|---|
| trunk | 5 | 188,153 | [169,899, 206,407] | ±9.70% |
| feature | 5 | 190,046 | [177,794, 202,298] | ±6.45% |
| Δ (feature / trunk - 1) | | +1.01% | CI overlap: YES | |

### Consumer throughput (records/sec read, 5M message run)

| side | N | mean | 95% CI (t=2.776, df=4) | half-width % |
|---|---|---|---|---|
| trunk | 5 | 267,182 | [209,354, 325,009] | ±21.64% |
| feature | 5 | 240,174 | [177,908, 302,440] | ±25.93% |
| Δ (feature / trunk - 1) | | -10.11% | CI overlap: YES | |

### Raw data

Trunk producer recs/sec: 195,587.54 · 193,244.18 · 161,906.61 · 195,564.59 · 194,461.73
Feature producer recs/sec: 184,291.03 · 175,944.82 · 193,595.85 · 195,740.68 · 200,658.16

Trunk consumer recs/sec: 186,154.94 · 277,078.85 · 276,251.81 · 300,162.02 · 296,260.64
Feature consumer recs/sec: 189,454.99 · 223,623.69 · 317,726.44 · 211,069.23 · 258,995.91

Source txt files (retained in session directory):
- `benchmarks/e2e/trunk-n5/producer-recs-per-sec.txt`
- `benchmarks/e2e/trunk-n5/consumer-recs-per-sec.txt`
- `benchmarks/e2e/feature-n5/producer-recs-per-sec.txt`
- `benchmarks/e2e/feature-n5/consumer-recs-per-sec.txt`

## Analysis

### Producer (+1.01%, CI overlap)

Directionally positive, magnitude well below the noise band. Consistent
with the Amdahl prediction: broker profile showed `Errors.forCode →
HashMap.get` at ~0.15% of broker self-CPU; a 75% win on that is a
~0.11% broker-side improvement, undetectable at N=5.

### Consumer (-10.11%, CI overlap)

Directionally negative. This is a **yellow flag** per the
"CI overlap ≠ harmless" rule. Investigating:

- **Pure variance**: consumer half-width is 22-26% at N=5. The point
  estimate is inside the noise band; statistical significance absent.
- **No known mechanism for a consumer regression from Errors.forCode**:
  the new array-lookup path is strictly faster than the old HashMap path
  at every benchmarked config (70-80%), and the consumer's cumulative
  time in forCode was small (~0.4%). There is no plausible mechanism by
  which replacing HashMap lookup with array lookup would SLOW the
  consumer by 10%.
- **Correlation with per-run variance on the trunk side**: trunk consumer
  first run was 186,155 rec/s vs the last four in the 276k-300k band —
  a 60% spread within trunk alone. Feature runs spread similarly
  (175k-200k on producer; 189k-317k on consumer). Same noise magnitude
  on both sides.
- **Workload shape**: the broker + producer + consumer share 4 vCPU.
  Consumer throughput is extremely sensitive to which run's producer
  happens to saturate the CPU at the critical moment. A fresh consumer
  group (with group-coordinator warmup) adds further variance.

Conclusion: the consumer regression is **noise-consistent** but
deserves a follow-up N=20-40 run on an isolated broker (dedicated
producer/consumer VMs) to rule out any subtle negative interaction.

### Expected E2E from Amdahl

Errors.forCode was 0.43% of consumer CPU cumulative and 0.15% of broker
CPU cumulative. A 75% reduction there predicts:
- Consumer E2E: 0.32% improvement (undetectable below 22-26% noise)
- Producer E2E: 0.11% improvement (undetectable)

Both predictions are well inside the observed noise bands on all metrics.

## Verdict

**KEEP as LIBRARY PRIMITIVE** — the JMH evidence is strong (70-80% on
4/4 configs with non-overlap CIs), the caller count (279 non-test sites
as re-verified by fresh grep on this tree) far exceeds the LIB-PRIM
gate, and correctness is preserved by the 3 equivalence tests in
ErrorsTest. The E2E is inconclusive (overlap) but consistent with the
Amdahl-predicted signal being smaller than the noise floor on a
single-box cluster at N=5.

**Not a strong-tier E2E keep on its own.** The campaign's strong-tier
claim requires stacking multiple wins, and the other two candidates
(Cand 1 Crc32C-ThreadLocal, Cand 2 PendingFetchNodeSet) were measured
DISCARDs. So the accumulated branch contains one LIB-PRIM keep whose
individual impact cannot be proven at E2E — but which is safe to land
on its pure-correctness + JMH strength.

## Follow-up suggestion for future sessions

- Re-run this E2E at N=20 or 40 with broker + producer + consumer on
  separate physical hosts (or at least isolated cgroups) to reduce the
  shared-CPU variance. At that N, the Amdahl-predicted 0.3% signal
  should be detectable if it's real.
- Pair with additional LIB-PRIM keeps (e.g. ApiKeys.forId, also
  HashMap<Short,ApiKeys>) to stack multiple 0.3% wins into a measurable
  2-3%.
