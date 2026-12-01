use crate::calibrate::CalibrationEvidence;
use crate::clock::{ClockConfig, ClockEvidence, DisciplinedClock};
use crate::correlate::{Correlator, CorrelatorConfig, IngestResult, OrphanReason, TimestampSample};
use crate::elect::{ElectionConfig, ElectionDecision, Elector, SourceDataset};
use crate::error::{Error, Result};
use crate::servo::{Servo, ServoConfig, ServoDecision};
use crate::trace::{TraceEvent, TraceVersion, TraceWriter};
use crate::types::{ClockDomain, ExchangeKey, PathId, SourceId, Timestamp};
use crate::wire::{ClockQuality, Header, Message};
use std::path::Path;

#[derive(Clone, Copy, Debug)]
pub struct SimulatedSource {
    pub id: SourceId,
    pub path: PathId,
    pub priority: u8,
    pub phase_offset_ns: i64,
    pub frequency_ppb: i64,
    pub forward_delay_ns: i64,
    pub reverse_delay_ns: i64,
}

impl SimulatedSource {
    pub fn master_time(&self, local_ns: i64) -> i64 {
        let drift = ((local_ns as i128 * self.frequency_ppb as i128) / 1_000_000_000) as i64;
        local_ns.saturating_sub(self.phase_offset_ns).saturating_add(drift)
    }

    pub fn dataset(&self) -> SourceDataset {
        SourceDataset { identity: self.id, quality: ClockQuality { priority1: self.priority, class: 6, accuracy: 0x21, variance: 100,
            priority2: self.priority, steps_removed: 0 }, time_source: 0x20 }
    }

    /// Measured forward-minus-reverse asymmetry of this loopback path.
    pub const fn measured_asymmetry_ns(&self) -> i64 {
        self.forward_delay_ns.saturating_sub(self.reverse_delay_ns)
    }
}

#[derive(Clone, Debug)]
pub struct ScenarioReport {
    pub name: String,
    pub elections: Vec<ElectionDecision>,
    pub samples: Vec<TimestampSample>,
    pub servo_decisions: Vec<ServoDecision>,
    pub clock_reads: Vec<ClockEvidence>,
    pub orphan_reasons: Vec<OrphanReason>,
    pub trace_records: usize,
    pub notes: Vec<String>,
}

impl ScenarioReport {
    fn new(name: impl Into<String>) -> Self {
        Self { name: name.into(), elections: Vec::new(), samples: Vec::new(), servo_decisions: Vec::new(),
            clock_reads: Vec::new(), orphan_reasons: Vec::new(), trace_records: 0, notes: Vec::new() }
    }

    pub fn render(&self) -> String {
        let mut output = format!("scenario={} elections={} samples={} decisions={} reads={} orphans={} trace_records={}\n",
            self.name, self.elections.len(), self.samples.len(), self.servo_decisions.len(), self.clock_reads.len(),
            self.orphan_reasons.len(), self.trace_records);
        for election in &self.elections {
            output.push_str(&format!("election epoch={} previous={:?} selected={:?} reason={:?} at={}\n",
                election.epoch, election.previous, election.selected, election.reason, election.at_ns));
        }
        if let Some(sample) = self.samples.last() {
            output.push_str(&format!("last_sample source={} path={} seq={} raw_offset_ns={} offset_ns={} delay_ns={} cal_rev={} uncertainty_ns={} degraded={}\n",
                sample.key.source, sample.key.path.0, sample.key.sequence, sample.raw_offset_ns, sample.offset_ns,
                sample.mean_path_delay_ns, sample.calibration.revision, sample.calibration.effective_uncertainty_ns,
                sample.calibration.degraded));
        }
        if let Some(read) = self.clock_reads.last() {
            output.push_str(&format!("clock corrected_ns={} error_ns={} revision={} state={:?}\n",
                read.corrected_ns, read.error_bound_ns, read.estimate_revision, read.state));
        }
        for note in &self.notes { output.push_str(&format!("note={note}\n")); }
        output
    }
}

pub struct Laboratory {
    domain_number: u8,
    domain: ClockDomain,
    elector: Elector,
    correlator: Correlator,
    servo: Servo,
    clock: DisciplinedClock,
    trace: Option<TraceWriter>,
}

impl Laboratory {
    pub fn new(trace_path: Option<&Path>) -> Result<Self> {
        Ok(Self {
            domain_number: 7,
            domain: ClockDomain::Simulated,
            elector: Elector::new(ElectionConfig { qualify_announces: 2, timeout_multiplier: 3, switch_holdoff_ns: 0 }),
            correlator: Correlator::new(CorrelatorConfig::default()),
            // The deterministic scenarios reacquire after source and path
            // switches; two samples are enough to demonstrate lock and the
            // degraded calibration state without padding every window.
            servo: Servo::new(ServoConfig { minimum_lock_samples: 2, ..ServoConfig::default() }),
            clock: DisciplinedClock::new(ClockDomain::Simulated, ClockConfig::default()),
            trace: trace_path.map(|path| TraceWriter::create(path, TraceVersion::V2)).transpose()?,
        })
    }

    fn append(&mut self, event: TraceEvent, report: &mut ScenarioReport) -> Result<()> {
        if let Some(trace) = &mut self.trace { trace.append(&event)?; report.trace_records += 1; }
        Ok(())
    }

    /// Publish calibration evidence for a loopback path.  In-flight exchanges
    /// that began under the previous revision are orphaned and recorded.
    pub fn calibrate_path(
        &mut self,
        evidence: CalibrationEvidence,
        now_ns: i64,
        report: &mut ScenarioReport,
    ) -> Result<()> {
        let before = self.correlator.orphans().len();
        self.correlator.publish_calibration(evidence, now_ns);
        let new_orphans: Vec<_> = self.correlator.orphans()[before..].to_vec();
        for orphan in new_orphans {
            report.orphan_reasons.push(orphan.reason);
            self.append(TraceEvent::Orphan { key: orphan.key, reason: orphan.reason, at_ns: now_ns }, report)?;
        }
        self.append(TraceEvent::Calibration(evidence), report)
    }

    /// Make `path` the active loopback path for the elected source.  Half
    /// exchanges left on the previous path can never be completed afterwards.
    pub fn switch_path(&mut self, path: PathId, now_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        let before = self.correlator.orphans().len();
        self.correlator.set_active_path(path, now_ns);
        let new_orphans: Vec<_> = self.correlator.orphans()[before..].to_vec();
        for orphan in new_orphans {
            report.orphan_reasons.push(orphan.reason);
            self.append(TraceEvent::Orphan { key: orphan.key, reason: orphan.reason, at_ns: now_ns }, report)?;
        }
        Ok(())
    }

    pub fn announce(&mut self, source: SimulatedSource, sequence: u16, now_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        if let Some(decision) = self.elector.observe_announce(source.dataset(), sequence, 250_000_000, now_ns) {
            self.apply_election(decision, report)?;
        }
        Ok(())
    }

    pub fn tick(&mut self, now_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        if let Some(decision) = self.elector.tick(now_ns) { self.apply_election(decision, report)?; }
        if let Some(estimate) = self.servo.tick(now_ns, 1_000_000_000) {
            self.clock.publish(estimate, Timestamp::new(self.domain, now_ns))?;
            self.append(TraceEvent::Estimate(estimate), report)?;
        }
        Ok(())
    }

    fn apply_election(&mut self, decision: ElectionDecision, report: &mut ScenarioReport) -> Result<()> {
        let before = self.correlator.orphans().len();
        self.correlator.set_active_source(decision.selected, decision.epoch, decision.at_ns);
        let new_orphans: Vec<_> = self.correlator.orphans()[before..].to_vec();
        for orphan in new_orphans {
            report.orphan_reasons.push(orphan.reason);
            self.append(TraceEvent::Orphan { key: orphan.key, reason: orphan.reason, at_ns: decision.at_ns }, report)?;
        }
        self.servo.select_source(decision.selected, decision.epoch, decision.at_ns);
        report.elections.push(decision);
        self.append(TraceEvent::Election(decision), report)
    }

    pub fn exchange(&mut self, source: SimulatedSource, sequence: u16, local_start_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        let (active, epoch) = self.elector.require_active()?;
        if active != source.id { return Err(Error::InvalidData("exchange source is not elected".into())); }
        let t1 = source.master_time(local_start_ns);
        let t2 = local_start_ns.saturating_add(source.forward_delay_ns);
        let t3 = t2.saturating_add(100_000);
        let t4 = source.master_time(t3).saturating_add(source.reverse_delay_ns);
        let header = |correction| Header {
            domain: self.domain_number, sequence, source: source.id, flags: Header::TWO_STEP,
            path: source.path, correction_nanos: correction,
        };
        let messages = [
            (Message::Sync { header: header(0), origin: None }, Timestamp::new(self.domain, t2)),
            (Message::FollowUp { header: header(0), precise_origin: Timestamp::new(self.domain, t1) }, Timestamp::new(self.domain, t2)),
            (Message::DelayReq { header: header(0), sent_at: Timestamp::new(self.domain, t3) }, Timestamp::new(self.domain, t3)),
            (Message::DelayResp { header: header(0), request_received_at: Timestamp::new(self.domain, t4), requester: SourceId::from_u64(0xfeed) }, Timestamp::new(self.domain, t3)),
        ];
        for (message, local_timestamp) in messages {
            let result = self.correlator.ingest(&message, local_timestamp, t3)?;
            self.handle_ingest(result, epoch, t3, report)?;
        }
        Ok(())
    }

    fn exchange_messages(source: &SimulatedSource, domain_number: u8, sequence: u16, local_start_ns: i64, domain: ClockDomain)
        -> [(Message, Timestamp); 4]
    {
        let t1 = source.master_time(local_start_ns);
        let t2 = local_start_ns.saturating_add(source.forward_delay_ns);
        let t3 = t2.saturating_add(100_000);
        let t4 = source.master_time(t3).saturating_add(source.reverse_delay_ns);
        let header = |correction| Header {
            domain: domain_number, sequence, source: source.id, flags: Header::TWO_STEP,
            path: source.path, correction_nanos: correction,
        };
        [
            (Message::Sync { header: header(0), origin: None }, Timestamp::new(domain, t2)),
            (Message::FollowUp { header: header(0), precise_origin: Timestamp::new(domain, t1) }, Timestamp::new(domain, t2)),
            (Message::DelayReq { header: header(0), sent_at: Timestamp::new(domain, t3) }, Timestamp::new(domain, t3)),
            (Message::DelayResp { header: header(0), request_received_at: Timestamp::new(domain, t4), requester: SourceId::from_u64(0xfeed) }, Timestamp::new(domain, t3)),
        ]
    }

    /// Deliver only the first two frames (Sync + FollowUp) of an exchange,
    /// leaving the other half in flight.  A path switch before the remaining
    /// frames arrive must prevent the two halves from publishing a sample.
    pub fn begin_exchange(&mut self, source: SimulatedSource, sequence: u16, local_start_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        let (_, epoch) = self.elector.require_active()?;
        let t3 = local_start_ns.saturating_add(source.forward_delay_ns).saturating_add(100_000);
        let messages = Self::exchange_messages(&source, self.domain_number, sequence, local_start_ns, self.domain);
        for (message, local_timestamp) in messages.into_iter().take(2) {
            let result = self.correlator.ingest(&message, local_timestamp, t3)?;
            self.handle_ingest(result, epoch, t3, report)?;
        }
        Ok(())
    }

    /// Deliver the remaining two frames (DelayReq + DelayResp) of an exchange.
    /// After a path switch the correlator rejects them as inactive-path
    /// traffic, so no sample is ever produced from the mixed halves.
    pub fn deliver_remaining(&mut self, source: SimulatedSource, sequence: u16, local_start_ns: i64, report: &mut ScenarioReport) -> Result<()> {
        let (_, epoch) = self.elector.require_active()?;
        let t3 = local_start_ns.saturating_add(source.forward_delay_ns).saturating_add(100_000);
        let messages = Self::exchange_messages(&source, self.domain_number, sequence, local_start_ns, self.domain);
        for (message, local_timestamp) in messages.into_iter().skip(2) {
            let result = self.correlator.ingest(&message, local_timestamp, t3)?;
            assert!(result.sample.is_none(), "late half of a switched-away exchange must not publish");
            self.handle_ingest(result, epoch, t3, report)?;
        }
        Ok(())
    }

    fn handle_ingest(
        &mut self,
        result: IngestResult,
        epoch: u64,
        completed_at_ns: i64,
        report: &mut ScenarioReport,
    ) -> Result<()> {
        if let Some(sample) = result.sample {
            if sample.key.epoch != epoch {
                return Err(Error::StaleEpoch { expected: epoch, actual: sample.key.epoch });
            }
            report.samples.push(sample);
            self.append(TraceEvent::Sample(sample), report)?;
            let decision = self.servo.ingest(sample);
            report.servo_decisions.push(decision);
            self.append(TraceEvent::Servo { decision }, report)?;
            if let Some(estimate) = decision.estimate {
                self.clock.publish(estimate, Timestamp::new(self.domain, completed_at_ns))?;
                self.append(TraceEvent::Estimate(estimate), report)?;
                let evidence = self.clock.read(Timestamp::new(self.domain, completed_at_ns.saturating_add(1_000_000)))?;
                report.clock_reads.push(evidence);
                self.append(TraceEvent::Clock(evidence), report)?;
            }
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        if let Some(trace) = &mut self.trace { trace.flush_durable()?; }
        Ok(())
    }
}

pub fn run_scenario(name: &str, trace_path: Option<&Path>) -> Result<ScenarioReport> {
    let primary = SimulatedSource { id: SourceId::from_u64(0x1001), path: PathId::ZERO, priority: 10, phase_offset_ns: 40_000,
        frequency_ppb: 1_200, forward_delay_ns: 80_000, reverse_delay_ns: 120_000 };
    let backup = SimulatedSource { id: SourceId::from_u64(0x2002), path: PathId::ZERO, priority: 20, phase_offset_ns: -90_000,
        frequency_ppb: -800, forward_delay_ns: 100_000, reverse_delay_ns: 100_000 };
    let mut lab = Laboratory::new(trace_path)?;
    let mut report = ScenarioReport::new(name);
    for sequence in 1..=2 { lab.announce(primary, sequence, sequence as i64 * 10_000_000, &mut report)?; }
    for sequence in 1..=2 { lab.announce(backup, sequence, 30_000_000 + sequence as i64 * 10_000_000, &mut report)?; }
    match name {
        "baseline" => {
            lab.calibrate_path(calibration_for(&primary, 0, None, 5_000), 0, &mut report)?;
            for sequence in 1..=12 { lab.exchange(primary, sequence, 1_000_000_000 * sequence as i64, &mut report)?; }
        }
        "delay-step" => {
            lab.calibrate_path(calibration_for(&primary, 0, None, 5_000), 0, &mut report)?;
            for sequence in 1..=6 { lab.exchange(primary, sequence, 1_000_000_000 * sequence as i64, &mut report)?; }
            let changed = SimulatedSource { forward_delay_ns: 2_500_000, ..primary };
            lab.exchange(changed, 7, 7_000_000_000, &mut report)?;
            for sequence in 8..=12 { lab.exchange(primary, sequence, 1_000_000_000 * sequence as i64, &mut report)?; }
            report.notes.push("one path-delay spike is retained in trace and rejected by the servo".into());
        }
        "source-failover" => {
            lab.calibrate_path(calibration_for(&primary, 0, None, 5_000), 0, &mut report)?;
            for sequence in 1..=6 { lab.exchange(primary, sequence, 1_000_000_000 * sequence as i64, &mut report)?; }
            for sequence in 3..=5 { lab.announce(backup, sequence, 6_500_000_000 + sequence as i64, &mut report)?; }
            lab.tick(7_000_000_000, &mut report)?;
            lab.calibrate_path(calibration_for(&backup, 0, None, 7_000), 7_000_000_000, &mut report)?;
            for sequence in 20..=27 { lab.exchange(backup, sequence, 8_000_000_000 + sequence as i64 * 1_000_000_000, &mut report)?; }
            report.notes.push("old-source exchanges are orphaned at the election epoch boundary".into());
        }
        "sequence-wrap" => {
            lab.calibrate_path(calibration_for(&primary, 0, None, 5_000), 0, &mut report)?;
            for (index, sequence) in [65534u16, 65535, 0, 1, 2, 3, 4].into_iter().enumerate() {
                lab.exchange(primary, sequence, 1_000_000_000 * (index as i64 + 1), &mut report)?;
            }
        }
        "dual-path" => run_dual_path(&mut lab, primary, &mut report)?,
        other => return Err(Error::InvalidData(format!("unknown scenario {other}"))),
    }
    lab.finish()?;
    Ok(report)
}

/// Build evidence describing the measured asymmetry of a simulated path.
fn calibration_for(
    source: &SimulatedSource,
    effective_from_ns: i64,
    expires_at_ns: Option<i64>,
    uncertainty_ns: u64,
) -> CalibrationEvidence {
    CalibrationEvidence {
        path: source.path,
        revision: 0,
        asymmetry_correction_ns: source.measured_asymmetry_ns(),
        uncertainty_ns,
        effective_from_ns,
        expires_at_ns,
        degraded_floor_ns: 250_000,
        degraded_drift_ppb: 100_000,
    }
}

/// One source, two loopback paths with different measured asymmetries.
///
/// The path switch orphans the half exchange in flight.  Path zero's
/// calibration then expires while path one keeps a tight, valid calibration:
/// the degraded path must inflate its own error rather than borrowing path
/// one's smaller bound, and it must leave the Locked state.  A fresh
/// calibration finally restores the lock.
fn run_dual_path(lab: &mut Laboratory, primary: SimulatedSource, report: &mut ScenarioReport) -> Result<()> {
    let path_zero = primary;
    let path_one = SimulatedSource {
        path: PathId(1),
        forward_delay_ns: 150_000,
        reverse_delay_ns: 50_000,
        ..primary
    };
    // Path zero evidence expires at t = 6s; path one stays valid and tight.
    lab.calibrate_path(
        CalibrationEvidence { path: PathId::ZERO, revision: 0, asymmetry_correction_ns: path_zero.measured_asymmetry_ns(),
            uncertainty_ns: 5_000, effective_from_ns: 0, expires_at_ns: Some(6_000_000_000),
            degraded_floor_ns: 250_000, degraded_drift_ppb: 100_000 },
        0, report,
    )?;
    lab.calibrate_path(calibration_for(&path_one, 0, None, 4_000), 0, report)?;

    for sequence in 1..=4u16 {
        lab.exchange(path_zero, sequence, 1_000_000_000 * sequence as i64, report)?;
    }

    // Open a half exchange on path zero, then switch paths mid-exchange.
    lab.begin_exchange(path_zero, 40, 4_500_000_000, report)?;
    lab.switch_path(PathId(1), 4_600_000_000, report)?;
    // The orphaned half must never produce a sample on either path.
    let samples_before = report.samples.len();
    lab.deliver_remaining(path_zero, 40, 4_700_000_000, report)?;
    debug_assert_eq!(report.samples.len(), samples_before, "half exchange never publishes");

    // Path one carries a different asymmetry but converges on the same offset.
    for sequence in 5..=8u16 {
        lab.exchange(path_one, sequence, 5_000_000_000 + sequence as i64 * 250_000_000, report)?;
    }

    // Go back to path zero after its evidence has expired.  Its tight past
    // bound must not be reused and path one's tight bound must not be borrowed.
    lab.switch_path(PathId::ZERO, 7_000_000_000, report)?;
    for sequence in 9..=12u16 {
        lab.exchange(path_zero, sequence, 7_000_000_000 + sequence as i64 * 250_000_000, report)?;
    }

    // A new calibration revision restores a valid, tight lock.
    let renewed = CalibrationEvidence {
        path: PathId::ZERO, revision: 0,
        asymmetry_correction_ns: path_zero.measured_asymmetry_ns(),
        uncertainty_ns: 6_000, effective_from_ns: 8_500_000_000, expires_at_ns: None,
        degraded_floor_ns: 250_000, degraded_drift_ppb: 100_000,
    };
    lab.calibrate_path(renewed, 8_500_000_000, report)?;
    for sequence in 13..=18u16 {
        lab.exchange(path_zero, sequence, 8_750_000_000 + sequence as i64 * 250_000_000, report)?;
    }

    // Record how differently the raw timestamps read on the two asymmetric
    // paths before calibration, and how close the calibrated offsets are.
    let raw_spread = report.samples.iter()
        .filter(|sample| sample.key.path == PathId(1))
        .map(|sample| sample.raw_offset_ns - sample.offset_ns)
        .next()
        .unwrap_or(0)
        .abs();
    report.notes.push(format!("path one raw-to-calibrated offset difference is {raw_spread} ns of asymmetry"));
    report.notes.push("half exchanges are orphaned at path switches; expired path evidence degrades instead of borrowing another path's error".into());
    Ok(())
}

pub fn write_v1_sample(path: &Path) -> Result<usize> {
    let source = SourceId::from_u64(0x0102_0304_0506_0708);
    let mut writer = TraceWriter::create(path, TraceVersion::V1)?;
    // v1 captures predate path calibration: the samples are attested to path
    // zero with permanent, zero-error evidence, which adds nothing to the
    // error bound and round-trips identically through the v1 codec.
    let attestation = crate::calibrate::CalibrationAttestation {
        path: PathId::ZERO, revision: 0, asymmetry_correction_ns: 0,
        effective_uncertainty_ns: 0, degraded: false,
    };
    for sequence in 1..=8u16 {
        let start = sequence as i64 * 1_000_000_000;
        let sample = TimestampSample::calculate(
            ExchangeKey { source, path: PathId::ZERO, domain: 7, sequence, epoch: 1 },
            Timestamp::new(ClockDomain::Simulated, start), Timestamp::new(ClockDomain::Simulated, start + 120_000),
            Timestamp::new(ClockDomain::Simulated, start + 220_000), Timestamp::new(ClockDomain::Simulated, start + 300_000),
            0, 0, attestation, start + 220_000,
        )?;
        writer.append(&TraceEvent::Sample(sample))?;
    }
    writer.flush_durable()?;
    Ok(8)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::LockState;

    #[test]
    fn baseline_reaches_locked_clock() {
        let report = run_scenario("baseline", None).unwrap();
        assert_eq!(report.samples.len(), 12);
        assert_eq!(report.clock_reads.last().unwrap().state, LockState::Locked);
        assert!(report.clock_reads.windows(2).all(|pair| pair[1].corrected_ns >= pair[0].corrected_ns));
    }

    #[test]
    fn failover_changes_epoch_and_source() {
        let report = run_scenario("source-failover", None).unwrap();
        assert!(report.elections.len() >= 2);
        assert_ne!(report.elections.first().unwrap().selected, report.elections.last().unwrap().selected);
    }

    #[test]
    fn dual_path_orphans_half_exchange_and_degrades_expired_evidence() {
        let report = run_scenario("dual-path", None).unwrap();
        // The mid-exchange path switch produced a path-switch orphan.
        assert!(report.orphan_reasons.contains(&OrphanReason::PathSwitch));
        // Sequence 40 never became a sample: half exchanges do not publish.
        assert!(report.samples.iter().all(|sample| sample.key.sequence != 40));

        let read_at = |state: LockState| report.clock_reads.iter().find(|read| read.state == state).copied();
        let locked = read_at(LockState::Locked).expect("a locked read while path zero evidence was valid");
        let degraded = read_at(LockState::Degraded).expect("a degraded read after path zero evidence expired");
        assert!(degraded.error_bound_ns >= 250_000);
        assert!(degraded.error_bound_ns > locked.error_bound_ns);
        let relocked = report.clock_reads.last().copied().unwrap();
        assert_eq!(relocked.state, LockState::Locked);
        assert!(relocked.error_bound_ns < degraded.error_bound_ns);

        // Each sample carries the evidence revision it was computed with.
        assert!(report.samples.iter().all(|sample| sample.calibration.revision > 0));
        // The degraded samples are explicitly flagged.
        assert!(report.samples.iter().any(|sample| sample.calibration.degraded));
    }

    #[test]
    fn calibrated_offsets_agree_across_asymmetric_paths() {
        let report = run_scenario("dual-path", None).unwrap();
        let average = |path: PathId| -> i64 {
            let offsets: Vec<i64> = report.samples.iter()
                .filter(|sample| sample.key.path == path && !sample.calibration.degraded)
                .map(|sample| sample.offset_ns)
                .collect();
            let total: i128 = offsets.iter().map(|value| *value as i128).sum();
            (total / offsets.len() as i128) as i64
        };
        let path_zero = average(PathId::ZERO);
        let path_one = average(PathId(1));
        // The raw offsets differ by tens of microseconds; calibrated offsets
        // of the same source must agree within a few microseconds.
        assert!((path_zero - path_one).abs() < 5_000, "path zero={path_zero} path one={path_one}");
        assert!(report.samples.iter().any(|sample| sample.key.path == PathId(1) && sample.raw_offset_ns != sample.offset_ns));
    }
}
