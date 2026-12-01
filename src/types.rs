use std::fmt::{Display, Formatter};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Default)]
pub struct SourceId(pub [u8; 8]);
impl SourceId {
    pub const ZERO: Self = Self([0; 8]);

    pub const fn from_u64(value: u64) -> Self {
        Self(value.to_be_bytes())
    }

    pub const fn as_u64(self) -> u64 {
        u64::from_be_bytes(self.0)
    }
}

impl Display for SourceId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for (index, byte) in self.0.iter().enumerate() {
            if index == 4 {
                f.write_str(":")?;
            }
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// Identity of the loopback path an exchange travelled.
///
/// The same [`SourceId`] can be reachable over more than one loopback path.
/// Each path carries its own round-trip asymmetry and its own calibration
/// evidence, so the path is part of exchange identity: two half-exchanges on
/// different paths must never be combined into one published sample.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Default)]
pub struct PathId(pub u8);

impl PathId {
    pub const ZERO: Self = Self(0);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(u8)]
pub enum ClockDomain {
    Realtime = 1,
    Monotonic = 2,
    Simulated = 3,
}

impl ClockDomain {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Realtime),
            2 => Some(Self::Monotonic),
            3 => Some(Self::Simulated),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Timestamp {
    pub domain: ClockDomain,
    pub nanos: i64,
}

impl Timestamp {
    pub const fn new(domain: ClockDomain, nanos: i64) -> Self {
        Self { domain, nanos }
    }

    pub fn checked_delta(self, earlier: Self) -> Option<i64> {
        (self.domain == earlier.domain).then(|| self.nanos.saturating_sub(earlier.nanos))
    }

    pub fn saturating_add(self, delta: i64) -> Self {
        Self { domain: self.domain, nanos: self.nanos.saturating_add(delta) }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ExchangeKey {
    pub source: SourceId,
    pub path: PathId,
    pub domain: u8,
    pub sequence: u16,
    pub epoch: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockState {
    FreeRun,
    Acquiring,
    Locked,
    Holdover,
    /// The path's calibration evidence has expired.  The estimate is still
    /// produced, but it is not a lock: the error bound is explicitly inflated
    /// from the path's own degraded evidence, never from another path.
    Degraded,
}

impl LockState {
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::FreeRun => 0,
            Self::Acquiring => 1,
            Self::Locked => 2,
            Self::Holdover => 3,
            Self::Degraded => 4,
        }
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::FreeRun),
            1 => Some(Self::Acquiring),
            2 => Some(Self::Locked),
            3 => Some(Self::Holdover),
            4 => Some(Self::Degraded),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SampleDisposition {
    Accepted,
    DelayOutlier,
    NegativeDelay,
    StaleEpoch,
    DomainMismatch,
    Duplicate,
    /// Message arrived on a path that is not the elected active path.
    InactivePath,
    /// The path currently has no calibration evidence, so no sample can be
    /// produced with a defensible error bound.
    UncalibratedPath,
    /// The exchange straddled a calibration replacement: its timestamps were
    /// taken under an evidence revision that is no longer current.
    StaleCalibration,
}

impl SampleDisposition {
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::Accepted => 0,
            Self::DelayOutlier => 1,
            Self::NegativeDelay => 2,
            Self::StaleEpoch => 3,
            Self::DomainMismatch => 4,
            Self::Duplicate => 5,
            Self::InactivePath => 6,
            Self::UncalibratedPath => 7,
            Self::StaleCalibration => 8,
        }
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Accepted),
            1 => Some(Self::DelayOutlier),
            2 => Some(Self::NegativeDelay),
            3 => Some(Self::StaleEpoch),
            4 => Some(Self::DomainMismatch),
            5 => Some(Self::Duplicate),
            6 => Some(Self::InactivePath),
            7 => Some(Self::UncalibratedPath),
            8 => Some(Self::StaleCalibration),
            _ => None,
        }
    }
}
