# PhaseCompass

PhaseCompass is a PTP-style clock discipline laboratory for a closed loopback network. It pairs two-way packet timestamps, elects a primary time source, estimates offset, path delay and frequency error, then exposes a monotonic corrected clock with an explicit error bound. Binary captures retain enough identity and decision evidence to reproduce source changes, path changes and estimator results.

The product has seven production responsibilities under `src/`: `wire`, `elect`, `calibrate`, `correlate`, `servo`, `clock` and `trace`. `lab` connects them for deterministic scenarios. The UDP binary uses the same wire codec on a real non-privileged loopback socket.

## Path calibration evidence

One time source can be reached over more than one loopback path, and the forward and reverse delays of a path need not match. The measured round-trip asymmetry makes the same clock offset read as two different raw values on the two paths. Each path therefore owns a `CalibrationEvidence` record (asymmetry correction, measurement uncertainty, monotonic revision, validity window).

* Every exchange is keyed by source **and** path and is attested to the evidence revision effective when the exchange starts. The finished `TimestampSample` carries that frozen attestation for life, so replaying an old sample always reuses the old evidence even after a newer calibration is published.
* The servo folds the window's largest per-sample calibration uncertainty into the error bound; a tight path can never subsidise a loose or stale path.
* Switching the active path, or replacing a path's calibration, orphans every in-flight half exchange. Two halves from different paths or revisions can never be combined into a published sample (recorded with an explicit orphan reason).
* Evidence past its expiry is retained and flagged `degraded`, never silently treated as valid and never replaced by another path's smaller uncertainty. Its bound is inflated by a degradation floor plus drift and the estimate leaves `Locked` for `Degraded` until a fresh calibration restores the lock.

## Build and test

```bash
cargo test --all-targets
cargo build --release --locked
```

The author verification runs these commands in the pinned remote Linux Docker environment. The repository has no third-party Rust dependencies.

## Deterministic scenarios

```bash
cargo run --bin phasecompass-lab -- baseline --trace /tmp/baseline.pccap
cargo run --bin phasecompass-lab -- delay-step --trace /tmp/delay-step.pccap
cargo run --bin phasecompass-lab -- source-failover --trace /tmp/failover.pccap
cargo run --bin phasecompass-lab -- dual-path --trace /tmp/dual-path.pccap
cargo run --bin phasecompass-lab -- sequence-wrap
cargo run --bin phasecompass-lab -- inspect /tmp/failover.pccap
cargo run --bin phasecompass-lab -- replay /tmp/dual-path.pccap
```

`delay-step` injects a single path-delay spike and keeps the raw sample while the servo rejects it. `source-failover` lets the primary expire, advances the election epoch and reacquires using a backup with a different phase and rate. `sequence-wrap` covers overlapping 16-bit sequence values without using the sequence alone as identity. `dual-path` reaches one source over two asymmetric loopback paths: a mid-exchange path switch orphans the half exchange, the calibrated offsets of both paths converge, and an expired calibration degrades the error bound (rather than borrowing the other path's tighter value) until a new calibration revision re-locks.

## v1 stock capture and migration

The v1 format stores fixed-source timestamp samples. It intentionally has no election, decision or clock-evidence records. Generate a native v1 stock file and migrate it without changing the four raw timestamps:

```bash
cargo run --bin phasecompass-lab -- make-v1 fixtures/v1-primary.pccap
cargo run --bin phasecompass-lab -- migrate-v1 fixtures/v1-primary.pccap /tmp/v2.pccap 0102030405060708 1
cargo run --bin phasecompass-lab -- replay /tmp/v2.pccap
```

The migration assigns the supplied source and election epoch. It does not infer those values from packet arrival order.

## Real loopback UDP

In one process, bind a non-privileged master port:

```bash
cargo run --bin phasecompass-udp -- master 127.0.0.1:43190
```

Then send a probe from another process:

```bash
cargo run --bin phasecompass-udp -- probe 127.0.0.1:43190
```

The exchange prints decoded request and response frames. It does not set the host clock, open a raw socket or contact an external service.

## Trace recovery

Each capture has a versioned file header and length-delimited CRC-protected records. `inspect` reports the last valid record boundary. The library recovery API truncates only a partial tail and never silently skips a checksum failure in a complete record.

