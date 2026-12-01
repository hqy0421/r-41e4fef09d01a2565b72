use phasecompass::calibrate::CalibrationAttestation;
use phasecompass::clock::{ClockConfig, DisciplinedClock};
use phasecompass::correlate::TimestampSample;
use phasecompass::servo::{AdjustmentKind, Estimate};
use phasecompass::trace::{migrate_v1_to_v2, TraceEvent, TraceReader, TraceVersion, TraceWriter};
use phasecompass::{ClockDomain, ExchangeKey, LockState, PathId, SourceId, Timestamp};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("phasecompass-contract-{name}-{}-{}", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()))
}

#[test]
fn v1_to_v2_keeps_all_timestamp_values() {
    let input = temp("v1");
    let output = temp("v2");
    let sample = TimestampSample {
        key: ExchangeKey { source: SourceId::ZERO, path: PathId::ZERO, domain: 0, sequence: 65535, epoch: 0 },
        timestamp_domain: ClockDomain::Simulated,
        t1_master_send: -100, t2_local_receive: 25, t3_local_send: 400, t4_master_receive: 505,
        sync_correction_ns: 4, delay_correction_ns: 7, raw_offset_ns: 8, offset_ns: 8, mean_path_delay_ns: 9,
        calibration: CalibrationAttestation {
            path: PathId::ZERO, revision: 0, asymmetry_correction_ns: 0,
            effective_uncertainty_ns: 0, degraded: false,
        },
        completed_at_ns: 600,
    };
    let mut writer = TraceWriter::create(&input, TraceVersion::V1).unwrap();
    writer.append(&TraceEvent::Sample(sample)).unwrap();
    writer.flush_durable().unwrap();
    migrate_v1_to_v2(&input, &output, SourceId::from_u64(44), 12).unwrap();
    let records = TraceReader::open(&output).unwrap().read_all().unwrap();
    let TraceEvent::Sample(actual) = records[0].event else { panic!() };
    assert_eq!((actual.t1_master_send, actual.t2_local_receive, actual.t3_local_send, actual.t4_master_receive), (-100, 25, 400, 505));
    assert_eq!(actual.key.source, SourceId::from_u64(44));
    assert_eq!(actual.key.epoch, 12);
    let _ = std::fs::remove_file(input); let _ = std::fs::remove_file(output);
}

#[test]
fn clock_evidence_is_bound_to_published_revision() {
    let domain = ClockDomain::Simulated;
    let mut clock = DisciplinedClock::new(domain, ClockConfig::default());
    let estimate = Estimate { revision: 17, source: SourceId::from_u64(3), election_epoch: 4, offset_ns: 200,
        mean_path_delay_ns: 100, frequency_ppb: 10, error_bound_ns: 50, state: LockState::Locked,
        adjustment: AdjustmentKind::Step, sample_time_ns: 1_000 };
    clock.publish(estimate, Timestamp::new(domain, 1_000)).unwrap();
    let evidence = clock.read(Timestamp::new(domain, 2_000)).unwrap();
    assert_eq!(evidence.estimate_revision, 17);
    assert_eq!(evidence.source, SourceId::from_u64(3));
    assert_eq!(evidence.election_epoch, 4);
}

#[test]
fn replay_keeps_each_sample_on_its_original_calibration_evidence() {
    use phasecompass::calibrate::{CalibrationEvidence, CalibrationRegistry};
    use phasecompass::trace::TraceEvent;

    let path = temp("replay-evidence");
    let path_id = PathId(2);
    // Revision 1: tight, valid evidence.
    let first = CalibrationEvidence {
        path: path_id, revision: 1, asymmetry_correction_ns: -40_000, uncertainty_ns: 5_000,
        effective_from_ns: 0, expires_at_ns: Some(1_000), degraded_floor_ns: 250_000,
        degraded_drift_ppb: 1_000_000,
    };
    // Revision 2: a later calibration with a different correction and a
    // smaller uncertainty.  Replayed revision-1 samples must not adopt it.
    let second = CalibrationEvidence {
        path: path_id, revision: 2, asymmetry_correction_ns: 100, uncertainty_ns: 10,
        effective_from_ns: 2_000, expires_at_ns: None, degraded_floor_ns: 1,
        degraded_drift_ppb: 0,
    };
    let sample = TimestampSample {
        key: ExchangeKey { source: SourceId::from_u64(7), path: path_id, domain: 1, sequence: 1, epoch: 1 },
        timestamp_domain: ClockDomain::Simulated,
        t1_master_send: 1_000, t2_local_receive: 1_120, t3_local_send: 2_100, t4_master_receive: 2_180,
        sync_correction_ns: 0, delay_correction_ns: 0, raw_offset_ns: 20, offset_ns: 20_020,
        mean_path_delay_ns: 100,
        calibration: CalibrationAttestation {
            path: path_id, revision: 1, asymmetry_correction_ns: -40_000,
            effective_uncertainty_ns: 250_000, degraded: true,
        },
        completed_at_ns: 1_500,
    };
    let mut writer = TraceWriter::create(&path, TraceVersion::V2).unwrap();
    writer.append(&TraceEvent::Calibration(first)).unwrap();
    writer.append(&TraceEvent::Calibration(second)).unwrap();
    writer.append(&TraceEvent::Sample(sample)).unwrap();
    writer.flush_durable().unwrap();

    // Replay rebuilds the registry, but the sample's own attestation is
    // authoritative: it stays on revision 1 with the degraded, inflated
    // uncertainty rather than borrowing revision 2's tight 10 ns.
    let records = TraceReader::open(&path).unwrap().read_all().unwrap();
    let mut registry = CalibrationRegistry::new();
    let mut replayed_sample = None;
    for record in records {
        match record.event {
            TraceEvent::Calibration(evidence) => registry.restore(evidence),
            TraceEvent::Sample(found) => replayed_sample = Some(found),
            other => panic!("unexpected event {other:?}"),
        }
    }
    let replayed = replayed_sample.unwrap();
    assert_eq!(replayed.calibration.revision, 1);
    assert_eq!(replayed.calibration.asymmetry_correction_ns, -40_000);
    assert_eq!(replayed.calibration.effective_uncertainty_ns, 250_000);
    assert!(replayed.calibration.degraded);
    assert_eq!(replayed.offset_ns, 20_020);
    // The registry itself does hold the newer, tighter evidence, proving the
    // sample did not silently pick it up.
    assert_eq!(registry.evidence_for(path_id).unwrap().revision, 2);
    assert_eq!(registry.evidence_for(path_id).unwrap().uncertainty_ns, 10);
    let _ = std::fs::remove_file(path);
}

