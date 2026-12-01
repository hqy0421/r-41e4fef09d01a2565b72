use crate::calibrate::{CalibrationAttestation, CalibrationEvidence, CalibrationRegistry};
use crate::error::{Error, Result};
use crate::types::{ClockDomain, ExchangeKey, PathId, SampleDisposition, SourceId, Timestamp};
use crate::wire::Message;
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CorrelatorConfig {
    pub max_inflight: usize,
    pub exchange_timeout_ns: i64,
    pub max_abs_correction_ns: i64,
}

impl Default for CorrelatorConfig {
    fn default() -> Self {
        Self { max_inflight: 1024, exchange_timeout_ns: 2_000_000_000, max_abs_correction_ns: 1_000_000_000 }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimestampSample {
    pub key: ExchangeKey,
    pub timestamp_domain: ClockDomain,
    pub t1_master_send: i64,
    pub t2_local_receive: i64,
    pub t3_local_send: i64,
    pub t4_master_receive: i64,
    pub sync_correction_ns: i64,
    pub delay_correction_ns: i64,
    /// Offset implied by the raw timestamps before path asymmetry correction.
    pub raw_offset_ns: i64,
    /// Published offset after applying this path's calibration evidence.
    pub offset_ns: i64,
    pub mean_path_delay_ns: i64,
    /// Calibration evidence frozen onto the exchange.  The sample carries it
    /// for life, so replay always interprets the sample with the exact
    /// evidence that was valid when the exchange ran.
    pub calibration: CalibrationAttestation,
    pub completed_at_ns: i64,
}

impl TimestampSample {
    #[allow(clippy::too_many_arguments)]
    pub fn calculate(
        key: ExchangeKey,
        t1: Timestamp,
        t2: Timestamp,
        t3: Timestamp,
        t4: Timestamp,
        sync_correction_ns: i64,
        delay_correction_ns: i64,
        calibration: CalibrationAttestation,
        completed_at_ns: i64,
    ) -> Result<Self> {
        if !(t1.domain == t2.domain && t2.domain == t3.domain && t3.domain == t4.domain) {
            return Err(Error::DomainMismatch);
        }
        if calibration.path != key.path {
            return Err(Error::InvalidData("calibration evidence does not belong to exchange path".into()));
        }
        let forward = t2.nanos.saturating_sub(t1.nanos).saturating_sub(sync_correction_ns);
        let reverse = t4.nanos.saturating_sub(t3.nanos).saturating_sub(delay_correction_ns);
        let raw_offset = forward.saturating_sub(reverse) / 2;
        let delay = forward.saturating_add(reverse) / 2;
        // Offset = (forward - reverse) / 2, and forward carries half of the
        // measured forward-minus-reverse asymmetry, so the calibrated offset
        // subtracts asymmetry / 2.
        let offset = raw_offset.saturating_sub(calibration.asymmetry_correction_ns / 2);
        Ok(Self {
            key,
            timestamp_domain: t1.domain,
            t1_master_send: t1.nanos,
            t2_local_receive: t2.nanos,
            t3_local_send: t3.nanos,
            t4_master_receive: t4.nanos,
            sync_correction_ns,
            delay_correction_ns,
            raw_offset_ns: raw_offset,
            offset_ns: offset,
            mean_path_delay_ns: delay,
            calibration,
            completed_at_ns,
        })
    }
}

#[derive(Clone, Debug)]
struct PartialExchange {
    key: ExchangeKey,
    t1: Option<Timestamp>,
    t2: Option<Timestamp>,
    t3: Option<Timestamp>,
    t4: Option<Timestamp>,
    sync_correction_ns: i64,
    delay_correction_ns: i64,
    /// Evidence snapshot taken when the first frame of the exchange arrived.
    /// A calibration revision change while the exchange is open makes it
    /// un-publishable; it is orphaned instead of mixing old and new evidence.
    attestation: Option<CalibrationAttestation>,
    first_seen_ns: i64,
    last_seen_ns: i64,
}

impl PartialExchange {
    fn new(key: ExchangeKey, now_ns: i64) -> Self {
        Self {
            key,
            t1: None,
            t2: None,
            t3: None,
            t4: None,
            sync_correction_ns: 0,
            delay_correction_ns: 0,
            attestation: None,
            first_seen_ns: now_ns,
            last_seen_ns: now_ns,
        }
    }

    fn complete(&self) -> bool { self.t1.is_some() && self.t2.is_some() && self.t3.is_some() && self.t4.is_some() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrphanReport {
    pub key: ExchangeKey,
    pub missing_t1: bool,
    pub missing_t2: bool,
    pub missing_t3: bool,
    pub missing_t4: bool,
    pub age_ns: i64,
    pub reason: OrphanReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrphanReason {
    Timeout,
    Capacity,
    SourceSwitch,
    PathSwitch,
    CalibrationRevision,
}

impl OrphanReason {
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::Timeout => 0,
            Self::Capacity => 1,
            Self::SourceSwitch => 2,
            Self::PathSwitch => 3,
            Self::CalibrationRevision => 4,
        }
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Timeout),
            1 => Some(Self::Capacity),
            2 => Some(Self::SourceSwitch),
            3 => Some(Self::PathSwitch),
            4 => Some(Self::CalibrationRevision),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct IngestResult {
    pub sample: Option<TimestampSample>,
    pub disposition: SampleDisposition,
}

pub struct Correlator {
    config: CorrelatorConfig,
    calibration: CalibrationRegistry,
    active_source: Option<SourceId>,
    active_path: PathId,
    active_epoch: u64,
    exchanges: HashMap<ExchangeKey, PartialExchange>,
    insertion_order: VecDeque<ExchangeKey>,
    published: HashSet<ExchangeKey>,
    orphaned: Vec<OrphanReport>,
}

impl Correlator {
    pub fn new(config: CorrelatorConfig) -> Self {
        Self {
            config,
            calibration: CalibrationRegistry::new(),
            active_source: None,
            active_path: PathId::ZERO,
            active_epoch: 0,
            exchanges: HashMap::new(),
            insertion_order: VecDeque::new(),
            published: HashSet::new(),
            orphaned: Vec::new(),
        }
    }

    pub fn calibration_registry(&mut self) -> &mut CalibrationRegistry { &mut self.calibration }
    pub fn calibration(&self) -> &CalibrationRegistry { &self.calibration }

    /// Publish or replace a path's calibration.  Any in-flight exchanges on
    /// that path that began under the previous revision are orphaned: mixing
    /// timestamps taken under two calibrations cannot yield a publishable
    /// sample.  The registry owns revision numbering, so a freshly published
    /// record always receives the next monotonic revision.
    pub fn publish_calibration(&mut self, mut evidence: CalibrationEvidence, now_ns: i64) {
        let path = evidence.path;
        let previous_revision = self.calibration.evidence_for(path).map(|old| old.revision);
        evidence.revision = self
            .calibration
            .evidence_for(path)
            .map(|old| old.revision.saturating_add(1))
            .unwrap_or(evidence.revision.max(1));
        self.calibration.restore(evidence);
        let replaced = previous_revision.is_some_and(|revision| revision != evidence.revision);
        if replaced {
            self.orphan_path(path, now_ns, OrphanReason::CalibrationRevision);
        }
    }

    pub fn set_active_source(&mut self, source: Option<SourceId>, epoch: u64, now_ns: i64) {
        if epoch == self.active_epoch && source == self.active_source { return; }
        self.expire_all(now_ns, OrphanReason::SourceSwitch);
        self.active_source = source;
        // A new election re-enters on the default path; each path must
        // re-publish calibration evidence before it can serve exchanges.
        self.active_path = PathId::ZERO;
        self.active_epoch = epoch;
    }

    /// Switch the active loopback path for the currently elected source.
    /// Every half-finished exchange on the previous path is orphaned: the two
    /// halves of an exchange must travel one path under one calibration.
    pub fn set_active_path(&mut self, path: PathId, now_ns: i64) {
        if path == self.active_path { return; }
        self.orphan_path(self.active_path, now_ns, OrphanReason::PathSwitch);
        self.active_path = path;
    }

    pub fn ingest(&mut self, message: &Message, local_timestamp: Timestamp, now_ns: i64) -> Result<IngestResult> {
        self.expire(now_ns);
        let header = message.header();
        let path = header.path;
        let key = ExchangeKey { source: header.source, path, domain: header.domain, sequence: header.sequence, epoch: self.active_epoch };
        if self.published.contains(&key) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Duplicate });
        }
        if self.active_source != Some(header.source) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch });
        }
        if path != self.active_path {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::InactivePath });
        }
        if header.correction_nanos.unsigned_abs() > self.config.max_abs_correction_ns as u64 {
            return Err(Error::InvalidData("correction exceeds configured bound".into()));
        }
        // The path must hold calibration evidence already effective at the
        // time the exchange begins.  No evidence means no defensible sample.
        let Some(attestation) = self.calibration.attest(path, now_ns, now_ns) else {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::UncalibratedPath });
        };
        let is_new = !self.exchanges.contains_key(&key);
        if is_new {
            let mut partial = PartialExchange::new(key, now_ns);
            partial.attestation = Some(attestation);
            self.exchanges.insert(key, partial);
            self.insertion_order.push_back(key);
        }
        let partial = self.exchanges.get_mut(&key).expect("inserted exchange");
        partial.last_seen_ns = now_ns;
        match message {
            Message::Sync { origin, .. } => {
                partial.t2 = Some(local_timestamp);
                partial.sync_correction_ns = header.correction_nanos;
                if let Some(origin) = origin { partial.t1 = Some(*origin); }
            }
            Message::FollowUp { precise_origin, .. } => {
                partial.t1 = Some(*precise_origin);
                partial.sync_correction_ns = partial.sync_correction_ns.saturating_add(header.correction_nanos);
            }
            Message::DelayReq { sent_at, .. } => partial.t3 = Some(*sent_at),
            Message::DelayResp { request_received_at, .. } => {
                partial.t4 = Some(*request_received_at);
                partial.delay_correction_ns = header.correction_nanos;
            }
            _ => return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted }),
        }
        if !partial.complete() {
            self.enforce_capacity(now_ns);
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted });
        }
        let partial = self.exchanges.remove(&key).unwrap();
        self.insertion_order.retain(|candidate| *candidate != key);
        let mut attestation = partial.attestation.expect("exchange opened with evidence");
        // If the calibration was replaced while the exchange was open the
        // revisions no longer match; the exchange is orphaned and must never be
        // published, since its timestamps span two evidence revisions.
        let still_current = self.calibration.evidence_for(path)
            .is_some_and(|evidence| evidence.revision == attestation.revision);
        if !still_current {
            self.record_orphan(&partial, now_ns, OrphanReason::CalibrationRevision);
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::StaleCalibration });
        }
        // Re-evaluate at completion time: an exchange that outlived its
        // validity window is published with degraded, inflated uncertainty.
        attestation = self.calibration.refresh_attestation(attestation, now_ns);
        let sample = TimestampSample::calculate(
            partial.key,
            partial.t1.unwrap(), partial.t2.unwrap(), partial.t3.unwrap(), partial.t4.unwrap(),
            partial.sync_correction_ns, partial.delay_correction_ns, attestation, now_ns,
        )?;
        self.published.insert(key);
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        Ok(IngestResult { sample: Some(sample), disposition })
    }

    /// Replay a previously published sample, e.g. from a trace.  The sample's
    /// own attestation is authoritative: it is interpreted with the evidence
    /// recorded on it, even if the registry has since moved to a newer
    /// calibration.
    pub fn ingest_sample(&mut self, sample: TimestampSample) -> IngestResult {
        if sample.key.epoch != self.active_epoch || self.active_source != Some(sample.key.source) {
            return IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch };
        }
        if !self.published.insert(sample.key) {
            return IngestResult { sample: None, disposition: SampleDisposition::Duplicate };
        }
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        IngestResult { sample: Some(sample), disposition }
    }

    fn enforce_capacity(&mut self, now_ns: i64) {
        while self.exchanges.len() > self.config.max_inflight {
            let Some(oldest) = self.insertion_order.pop_front() else { break; };
            if let Some(partial) = self.exchanges.remove(&oldest) {
                self.record_orphan(&partial, now_ns, OrphanReason::Capacity);
            }
        }
    }

    pub fn expire(&mut self, now_ns: i64) {
        let expired: Vec<_> = self.exchanges.iter()
            .filter(|(_, partial)| now_ns.saturating_sub(partial.first_seen_ns) > self.config.exchange_timeout_ns)
            .map(|(key, _)| *key).collect();
        for key in expired {
            if let Some(partial) = self.exchanges.remove(&key) {
                self.record_orphan(&partial, now_ns, OrphanReason::Timeout);
            }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    fn expire_all(&mut self, now_ns: i64, reason: OrphanReason) {
        let exchanges = std::mem::take(&mut self.exchanges);
        for partial in exchanges.values() { self.record_orphan(partial, now_ns, reason); }
        self.insertion_order.clear();
    }

    fn orphan_path(&mut self, path: PathId, now_ns: i64, reason: OrphanReason) {
        let on_path: Vec<_> = self.exchanges.iter()
            .filter(|(key, _)| key.path == path)
            .map(|(key, _)| *key).collect();
        for key in on_path {
            if let Some(partial) = self.exchanges.remove(&key) { self.record_orphan(&partial, now_ns, reason); }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    fn record_orphan(&mut self, partial: &PartialExchange, now_ns: i64, reason: OrphanReason) {
        self.orphaned.push(OrphanReport {
            key: partial.key,
            missing_t1: partial.t1.is_none(), missing_t2: partial.t2.is_none(),
            missing_t3: partial.t3.is_none(), missing_t4: partial.t4.is_none(),
            age_ns: now_ns.saturating_sub(partial.first_seen_ns),
            reason,
        });
    }

    pub fn orphans(&self) -> &[OrphanReport] { &self.orphaned }
    pub fn inflight(&self) -> usize { self.exchanges.len() }
    pub fn active_epoch(&self) -> u64 { self.active_epoch }
    pub fn active_path(&self) -> PathId { self.active_path }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Header;

    const SOURCE: SourceId = SourceId::from_u64(1);

    fn header(path: PathId, sequence: u16) -> Header {
        Header { domain: 1, sequence, source: SOURCE, flags: Header::TWO_STEP, path, correction_nanos: 0 }
    }

    fn calibrated_correlator(now_ns: i64) -> Correlator {
        let mut correlator = Correlator::new(CorrelatorConfig::default());
        correlator.set_active_source(Some(SOURCE), 1, now_ns);
        correlator.calibration_registry().publish(
            PathId::ZERO, -40_000, 5_000, 0, None, 100_000, 1_000_000,
        );
        correlator
    }

    #[test]
    fn out_of_order_two_step_exchange_completes() {
        let mut c = calibrated_correlator(0);
        let d = ClockDomain::Simulated;
        let messages = [
            Message::FollowUp { header: header(PathId::ZERO, 7), precise_origin: Timestamp::new(d, 1_000) },
            Message::Sync { header: header(PathId::ZERO, 7), origin: None },
            Message::DelayReq { header: header(PathId::ZERO, 7), sent_at: Timestamp::new(d, 2_100) },
            Message::DelayResp { header: header(PathId::ZERO, 7), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&messages[1], Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&messages[2], Timestamp::new(d, 2_100), 3).unwrap();
        let result = c.ingest(&messages[3], Timestamp::new(d, 0), 4).unwrap();
        let sample = result.sample.unwrap();
        assert_eq!(sample.mean_path_delay_ns, 100);
        // raw offset is 20; asymmetry -40_000 contributes +20_000.
        assert_eq!(sample.raw_offset_ns, 20);
        assert_eq!(sample.offset_ns, 20_020);
        assert_eq!(sample.calibration.path, PathId::ZERO);
        assert_eq!(sample.calibration.effective_uncertainty_ns, 5_000);
    }

    #[test]
    fn switching_epoch_orphans_old_exchange() {
        let mut c = calibrated_correlator(0);
        c.ingest(&Message::Sync { header: header(PathId::ZERO, 2), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 1).unwrap();
        c.set_active_source(Some(SourceId::from_u64(2)), 2, 2);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.orphans().len(), 1);
        assert_eq!(c.orphans()[0].reason, OrphanReason::SourceSwitch);
    }

    #[test]
    fn half_exchange_is_orphaned_on_path_switch_and_never_publishes() {
        let mut c = calibrated_correlator(0);
        let d = ClockDomain::Simulated;
        // First two frames of an exchange on path 0.
        c.ingest(&Message::Sync { header: header(PathId::ZERO, 5), origin: None }, Timestamp::new(d, 10), 1).unwrap();
        c.ingest(&Message::FollowUp { header: header(PathId::ZERO, 5), precise_origin: Timestamp::new(d, 0) }, Timestamp::new(d, 10), 2).unwrap();
        assert_eq!(c.inflight(), 1);
        c.calibration_registry().publish(PathId(1), 0, 8_000, 0, None, 200_000, 0);
        c.set_active_path(PathId(1), 3);
        assert_eq!(c.inflight(), 0);
        let orphan = &c.orphans()[0];
        assert_eq!(orphan.reason, OrphanReason::PathSwitch);
        assert!(orphan.missing_t3 && orphan.missing_t4);
        // Late arrivals of the old path are rejected, never completed.
        let late = c.ingest(
            &Message::DelayReq { header: header(PathId::ZERO, 5), sent_at: Timestamp::new(d, 20) },
            Timestamp::new(d, 20), 4,
        ).unwrap();
        assert_eq!(late.disposition, SampleDisposition::InactivePath);
        assert!(late.sample.is_none());
    }

    #[test]
    fn uncalibrated_path_cannot_start_an_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SOURCE), 1, 0);
        let d = ClockDomain::Simulated;
        // The active path (zero) has no calibration evidence at all.
        let result = c.ingest(
            &Message::Sync { header: header(PathId::ZERO, 1), origin: None },
            Timestamp::new(d, 10), 1,
        ).unwrap();
        assert_eq!(result.disposition, SampleDisposition::UncalibratedPath);
        assert_eq!(c.inflight(), 0);
        // A frame on a non-active path is rejected before calibration lookup.
        let inactive = c.ingest(
            &Message::Sync { header: header(PathId(7), 1), origin: None },
            Timestamp::new(d, 10), 1,
        ).unwrap();
        assert_eq!(inactive.disposition, SampleDisposition::InactivePath);
    }

    #[test]
    fn calibration_replacement_orphans_inflight_exchange() {
        let mut c = calibrated_correlator(0);
        let d = ClockDomain::Simulated;
        c.ingest(&Message::Sync { header: header(PathId::ZERO, 9), origin: None }, Timestamp::new(d, 10), 1).unwrap();
        let previous = c.calibration().evidence_for(PathId::ZERO).unwrap().revision;
        let new = CalibrationEvidence {
            path: PathId::ZERO, revision: previous + 1, asymmetry_correction_ns: 100,
            uncertainty_ns: 9_000, effective_from_ns: 0, expires_at_ns: None,
            degraded_floor_ns: 1, degraded_drift_ppb: 0,
        };
        c.publish_calibration(new, 2);
        assert_eq!(c.orphans()[0].reason, OrphanReason::CalibrationRevision);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.calibration().evidence_for(PathId::ZERO).unwrap().revision, previous + 1);
    }

    #[test]
    fn exchange_completing_after_replacement_is_stale_calibration() {
        let mut c = calibrated_correlator(0);
        let d = ClockDomain::Simulated;
        // Complete three of four frames under revision 1.
        c.ingest(&Message::FollowUp { header: header(PathId::ZERO, 11), precise_origin: Timestamp::new(d, 1_000) }, Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&Message::Sync { header: header(PathId::ZERO, 11), origin: None }, Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&Message::DelayReq { header: header(PathId::ZERO, 11), sent_at: Timestamp::new(d, 2_100) }, Timestamp::new(d, 2_100), 3).unwrap();
        assert_eq!(c.inflight(), 1);
        // Simulate the registry moving to a new revision while the exchange is
        // still open (the completion-time guard must catch it even if an orphan
        // sweep were somehow missed).
        let previous = c.calibration().evidence_for(PathId::ZERO).unwrap().revision;
        c.calibration_registry().restore(CalibrationEvidence {
            path: PathId::ZERO, revision: previous + 1, asymmetry_correction_ns: 0,
            uncertainty_ns: 1, effective_from_ns: 0, expires_at_ns: None,
            degraded_floor_ns: 1, degraded_drift_ppb: 0,
        });
        let result = c.ingest(
            &Message::DelayResp { header: header(PathId::ZERO, 11), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
            Timestamp::new(d, 0), 5,
        ).unwrap();
        assert!(result.sample.is_none());
        assert_eq!(result.disposition, SampleDisposition::StaleCalibration);
        assert!(c.orphans().iter().any(|orphan| orphan.reason == OrphanReason::CalibrationRevision));
    }

    #[test]
    fn exchange_outliving_calibration_is_published_degraded() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SOURCE), 1, 0);
        c.calibration_registry().publish(PathId::ZERO, 0, 5_000, 0, Some(100), 50_000, 1_000_000);
        let d = ClockDomain::Simulated;
        c.ingest(&Message::Sync { header: header(PathId::ZERO, 3), origin: None }, Timestamp::new(d, 10), 10).unwrap();
        c.ingest(&Message::FollowUp { header: header(PathId::ZERO, 3), precise_origin: Timestamp::new(d, 0) }, Timestamp::new(d, 10), 11).unwrap();
        c.ingest(&Message::DelayReq { header: header(PathId::ZERO, 3), sent_at: Timestamp::new(d, 20) }, Timestamp::new(d, 20), 20).unwrap();
        let result = c.ingest(
            &Message::DelayResp { header: header(PathId::ZERO, 3), request_received_at: Timestamp::new(d, 30), requester: SourceId::from_u64(9) },
            Timestamp::new(d, 20), 200,
        ).unwrap();
        let sample = result.sample.unwrap();
        assert!(sample.calibration.degraded);
        assert_eq!(sample.calibration.effective_uncertainty_ns, 50_000);
    }
}
