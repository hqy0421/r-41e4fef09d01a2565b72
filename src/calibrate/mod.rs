//! Per-path calibration evidence.
//!
//! A single time source can be reached over more than one loopback path.
//! The two directions of a path need not have equal delay, so the raw
//! two-way exchange on each path converts the same clock offset into a
//! different number unless the path's measured asymmetry is corrected.
//!
//! Every [`CalibrationEvidence`] is owned by one [`crate::types::PathId`] and
//! carries:
//!
//! * the measured forward-minus-reverse asymmetry correction,
//! * the uncertainty of that measurement (the calibration's own error),
//! * a monotonic revision that changes whenever the measurement is replaced,
//! * an optional validity window after which the evidence is *expired*.
//!
//! An exchange never reaches into the registry while it is being computed.
//! When an exchange starts, the registry hands back a frozen
//! [`CalibrationAttestation`]; the finished sample carries that snapshot for
//! its whole life.  Replaying an old sample therefore always reuses the old
//! evidence, even after a newer calibration has been published.
//!
//! Expired evidence is never silently treated as valid and never replaced by
//! evidence belonging to another path.  It is retained, flagged as degraded,
//! and its uncertainty is inflated by an explicit floor plus time-dependent
//! drift so that a stale path can no longer display a tight, locked bound.

use crate::types::PathId;
use std::collections::BTreeMap;

/// One measured calibration of one loopback path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CalibrationEvidence {
    pub path: PathId,
    /// Bumped on every replacement of this path's calibration.
    pub revision: u64,
    /// Measured forward-delay minus reverse-delay in nanoseconds.  The
    /// corrected offset is `raw_offset - asymmetry_correction_ns / 2`.
    pub asymmetry_correction_ns: i64,
    /// Uncertainty of the asymmetry measurement while the evidence is valid.
    pub uncertainty_ns: u64,
    /// Time at which this evidence first applies (inclusive).
    pub effective_from_ns: i64,
    /// Time after which this evidence is expired.  `None` means it never
    /// expires on its own.
    pub expires_at_ns: Option<i64>,
    /// Error floor applied once the evidence is expired.
    pub degraded_floor_ns: u64,
    /// Extra error per second of staleness after expiry.
    pub degraded_drift_ppb: u64,
}

impl CalibrationEvidence {
    pub const fn is_expired_at(&self, now_ns: i64) -> bool {
        match self.expires_at_ns {
            Some(expires_at) => now_ns > expires_at,
            None => false,
        }
    }

    /// The uncertainty of this evidence when used at `now_ns`.
    ///
    /// Within the validity window this is the measured uncertainty.  After
    /// expiry it is the degraded floor plus drift accumulated since expiry.
    /// The value only grows; a smaller uncertainty from another path is
    /// never consulted here.
    pub fn effective_uncertainty_ns(&self, now_ns: i64) -> u64 {
        if !self.is_expired_at(now_ns) {
            return self.uncertainty_ns;
        }
        let stale_for = match self.expires_at_ns {
            Some(expires_at) => now_ns.saturating_sub(expires_at).max(0) as u128,
            None => 0,
        };
        let drift = (stale_for * self.degraded_drift_ppb as u128 / 1_000_000_000) as u64;
        self.uncertainty_ns.max(self.degraded_floor_ns).saturating_add(drift)
    }
}

/// Immutable evidence snapshot frozen onto one exchange at its first message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CalibrationAttestation {
    pub path: PathId,
    pub revision: u64,
    pub asymmetry_correction_ns: i64,
    /// Uncertainty computed at exchange completion time.  It already includes
    /// degradation if the evidence expired while the exchange was in flight.
    pub effective_uncertainty_ns: u64,
    pub degraded: bool,
}

/// Holds the latest calibration of every known path.
#[derive(Clone, Debug, Default)]
pub struct CalibrationRegistry {
    evidence: BTreeMap<u8, CalibrationEvidence>,
    next_revision: u64,
}

impl CalibrationRegistry {
    pub fn new() -> Self {
        Self { evidence: BTreeMap::new(), next_revision: 0 }
    }

    /// Publish a calibration for a path.  The registry assigns the monotonic
    /// revision and returns the stored evidence.
    pub fn publish(
        &mut self,
        path: PathId,
        asymmetry_correction_ns: i64,
        uncertainty_ns: u64,
        effective_from_ns: i64,
        expires_at_ns: Option<i64>,
        degraded_floor_ns: u64,
        degraded_drift_ppb: u64,
    ) -> CalibrationEvidence {
        self.next_revision = self.next_revision.saturating_add(1);
        let evidence = CalibrationEvidence {
            path,
            revision: self.next_revision,
            asymmetry_correction_ns,
            uncertainty_ns,
            effective_from_ns,
            expires_at_ns,
            degraded_floor_ns,
            degraded_drift_ppb,
        };
        self.evidence.insert(path.0, evidence);
        evidence
    }

    /// Re-publish an evidence record with its original revision.  Used when a
    /// trace is replayed so that sample attestations keep matching the
    /// calibration record they were originally computed against.
    pub fn restore(&mut self, evidence: CalibrationEvidence) {
        self.next_revision = self.next_revision.max(evidence.revision);
        self.evidence.insert(evidence.path.0, evidence);
    }

    pub fn evidence_for(&self, path: PathId) -> Option<&CalibrationEvidence> {
        self.evidence.get(&path.0)
    }

    pub fn is_calibrated(&self, path: PathId, now_ns: i64) -> bool {
        self.evidence_for(path).is_some_and(|evidence| now_ns >= evidence.effective_from_ns)
    }

    /// Freeze the evidence of a path onto an exchange.
    ///
    /// Returns `None` when the path has no calibration effective at
    /// `start_ns`.  The uncertainty is evaluated again at `complete_ns` so an
    /// exchange that outlives its calibration is attested as degraded rather
    /// than silently keeping its old tight bound.
    pub fn attest(&self, path: PathId, start_ns: i64, complete_ns: i64) -> Option<CalibrationAttestation> {
        let evidence = self.evidence_for(path)?;
        if start_ns < evidence.effective_from_ns {
            return None;
        }
        Some(CalibrationAttestation {
            path: evidence.path,
            revision: evidence.revision,
            asymmetry_correction_ns: evidence.asymmetry_correction_ns,
            effective_uncertainty_ns: evidence.effective_uncertainty_ns(complete_ns),
            degraded: evidence.is_expired_at(complete_ns),
        })
    }

    /// Re-evaluate an existing attestation at a later time.  Used when an
    /// exchange that began on valid evidence only completes after expiry.
    pub fn refresh_attestation(
        &self,
        attestation: CalibrationAttestation,
        complete_ns: i64,
    ) -> CalibrationAttestation {
        match self.evidence_for(attestation.path) {
            // A different revision means the exchange straddled a calibration
            // boundary; the caller must orphan it instead of mixing evidence.
            Some(evidence) if evidence.revision == attestation.revision => CalibrationAttestation {
                effective_uncertainty_ns: evidence.effective_uncertainty_ns(complete_ns),
                degraded: evidence.is_expired_at(complete_ns),
                ..attestation
            },
            _ => attestation,
        }
    }

    pub fn calibrated_paths(&self) -> impl Iterator<Item = &CalibrationEvidence> {
        self.evidence.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> CalibrationRegistry {
        let mut registry = CalibrationRegistry::new();
        registry.publish(PathId::ZERO, -40_000, 5_000, 0, Some(1_000), 100_000, 1_000_000);
        registry
    }

    #[test]
    fn valid_evidence_keeps_measured_uncertainty() {
        let registry = registry();
        let attestation = registry.attest(PathId::ZERO, 0, 500).unwrap();
        assert_eq!(attestation.effective_uncertainty_ns, 5_000);
        assert!(!attestation.degraded);
        assert_eq!(attestation.revision, 1);
    }

    #[test]
    fn expired_evidence_is_degraded_and_only_grows() {
        let registry = registry();
        let at_expiry = registry.attest(PathId::ZERO, 0, 1_001).unwrap();
        assert!(at_expiry.degraded);
        assert_eq!(at_expiry.effective_uncertainty_ns, 100_000);
        let later = registry.attest(PathId::ZERO, 0, 2_001).unwrap();
        // 1_000 ns stale at 1_000_000 ppb -> 1 ns of drift, floor dominates.
        assert!(later.effective_uncertainty_ns >= at_expiry.effective_uncertainty_ns);
        assert!(later.degraded);
    }

    #[test]
    fn uncalibrated_path_cannot_attest() {
        let registry = registry();
        assert!(registry.attest(PathId(9), 0, 10).is_none());
        // Evidence not yet effective at the exchange start is unusable.
        let mut future = CalibrationRegistry::new();
        future.publish(PathId(1), 0, 100, 5_000, None, 1_000, 0);
        assert!(future.attest(PathId(1), 4_999, 5_010).is_none());
    }

    #[test]
    fn revision_bumps_and_refresh_keeps_old_revision_snapshot() {
        let mut registry = registry();
        let first = registry.attest(PathId::ZERO, 0, 10).unwrap();
        let second = registry.publish(PathId::ZERO, 10, 7_000, 0, None, 1, 0);
        assert_eq!(second.revision, 2);
        // The old attestation must not be reinterpreted with the new revision.
        let refreshed = registry.refresh_attestation(first, 20);
        assert_eq!(refreshed.revision, 1);
        assert_eq!(refreshed.asymmetry_correction_ns, -40_000);
    }
}
