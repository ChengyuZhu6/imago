//! Runtime checks for writes into the QCOW2 metadata file.

use super::*;

/// Active metadata to protect from overlapping payload writes, reclamation and fresh L1/L2 writes.
///
/// All checks are enabled by default. These options do not affect writable-open ownership
/// validation. Inactive snapshot tables and bitmap metadata are outside the runtime check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Qcow2OverlapChecks {
    /// Main image header cluster.
    pub header: bool,
    /// Active L1 table.
    pub active_l1: bool,
    /// L2 tables referenced by the active L1 table.
    pub active_l2: bool,
    /// Current refcount table.
    pub refcount_table: bool,
    /// Refcount blocks referenced by the current refcount table.
    pub refcount_blocks: bool,
}

impl Qcow2OverlapChecks {
    /// Disable all runtime overlap checks.
    pub const NONE: Self = Self {
        header: false,
        active_l1: false,
        active_l2: false,
        refcount_table: false,
        refcount_blocks: false,
    };
}

impl Default for Qcow2OverlapChecks {
    fn default() -> Self {
        Self {
            header: true,
            active_l1: true,
            active_l2: true,
            refcount_table: true,
            refcount_blocks: true,
        }
    }
}

#[maybe_async]
impl<S: Storage, F: WrappedFormat<S>> Qcow2<S, F> {
    /// Set the runtime overlap checks for this image.
    pub fn set_overlap_checks(&mut self, checks: Qcow2OverlapChecks) {
        self.overlap_checks = checks;
    }
}
