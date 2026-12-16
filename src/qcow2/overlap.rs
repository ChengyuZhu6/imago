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

    /// Check a write mapping when payload and metadata share storage.
    pub(super) async fn check_payload_overlap(&self, offset: u64, length: u64) -> io::Result<()> {
        if self.header.external_data_file() || self.overlap_checks == Qcow2OverlapChecks::NONE {
            return Ok(());
        }
        let l1 = self.l1_table.read().await;
        self.check_metadata_overlap(&l1, offset, length).await
    }

    /// Check a host range while keeping the L1 table stable before locking the allocator.
    pub(super) async fn check_metadata_overlap(
        &self,
        l1: &L1Table,
        offset: u64,
        length: u64,
    ) -> io::Result<()> {
        let checks = self.overlap_checks;
        if length == 0 || checks == Qcow2OverlapChecks::NONE {
            return Ok(());
        }

        let end = offset
            .checked_add(length)
            .ok_or_else(|| invalid_data("QCOW2 write range overflow"))?;
        let cb = self.header.cluster_bits();
        let target = (offset >> cb)..=((end - 1) >> cb);

        check_l1_overlap(checks, l1, &target, cb)?;

        if checks.refcount_table || checks.refcount_blocks {
            self.allocator()
                .await?
                .check_refcount_overlap(checks, &target)?;
        }
        Ok(())
    }
}

/// Reject a host cluster range intersecting the selected header and L1/L2 structures.
pub(super) fn check_l1_overlap(
    checks: Qcow2OverlapChecks,
    l1: &L1Table,
    target: &std::ops::RangeInclusive<u64>,
    cb: u32,
) -> io::Result<()> {
    if checks.header && target.contains(&0) {
        return Err(invalid_data("QCOW2 write overlaps the header"));
    }
    if checks.active_l1 {
        if let Some(start) = l1.get_cluster() {
            if start.0 <= *target.end() && start.0 + l1.cluster_count().0 > *target.start() {
                return Err(invalid_data("QCOW2 write overlaps the active L1 table"));
            }
        }
    }
    // ponytail: Walk the L1 table. Index the L2 offsets if this scan becomes a bottleneck.
    if checks.active_l2
        && (0..l1.entries()).any(|i| {
            l1.get(i)
                .l2_offset()
                .is_some_and(|offset| target.contains(&offset.cluster(cb).0))
        })
    {
        return Err(invalid_data("QCOW2 write overlaps an active L2 table"));
    }

    Ok(())
}
