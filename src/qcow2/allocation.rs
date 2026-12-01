//! Cluster allocation.
//!
//! Functionality for allocating single clusters and ranges of clusters, and general handling of
//! refcount structures.

use super::*;
use crate::sync_primitives::MutexGuard;
use parking_lot::Mutex as SyncMutex;
use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use tracing::{event, warn, Level};

/// List of clusters that are no longer in use, and should be freed.
///
/// Shared between [`Qcow2`] and its [`Allocator`].
#[derive(Default)]
pub(super) struct ClustersToFreeList {
    /// The list itself.
    ///
    /// Synchronous mutex because it is never to be held across `.await` points.
    list: SyncMutex<Vec<ClustersToFreeEntry>>,
}

impl ClustersToFreeList {
    /// Mark `entry` as a cluster to be freed.
    pub fn push(&self, entry: ClustersToFreeEntry) {
        self.list.lock().push(entry);
    }

    /// Check whether the list is empty.
    pub fn is_empty(&self) -> bool {
        self.list.lock().is_empty()
    }

    /// Remove all entries from the list and return them.
    pub fn take(&self) -> Vec<ClustersToFreeEntry> {
        mem::take(&mut *self.list.lock())
    }

    /// Create a guard that enters `entry` into the list when dropped, unless disarmed.
    ///
    /// This is for use in allocation paths, where a cluster is allocated, not yet hooked up, and
    /// anything might cause the hooking-up not to happen, in which case `entry` should be dropped.
    /// Once it is hooked up, the guard will be disarmed, thus making the cluster permanent.
    pub fn pending_guard(self: &Arc<Self>, entry: ClustersToFreeEntry) -> PendingClusters {
        PendingClusters {
            clusters_to_free: Arc::clone(self),
            entry: Some(entry),
        }
    }
}

/// Guard for newly allocated clusters that are not yet referenced by any metadata.
///
/// If the operation that allocated them fails or is cancelled (i.e. its future is dropped) before
/// it can reference them, dropping this guard enters them into [`ClustersToFreeList`], so they are
/// not leaked.  Once they are referenced (at least in memory), disarm the guard.
#[must_use = "Dropping the guard frees the clusters"]
pub(super) struct PendingClusters {
    /// List to enter the clusters into.
    clusters_to_free: Arc<ClustersToFreeList>,

    /// The clusters; `None` when disarmed.
    entry: Option<ClustersToFreeEntry>,
}

impl PendingClusters {
    /// First cluster of the allocation.
    pub fn cluster(&self) -> HostCluster {
        // Only `None` after `make_persistent()`, which consumes `self`
        self.entry.as_ref().unwrap().first_cluster
    }

    /// Disarm the guard, moving the clusters from a pending state (to be freed when something goes
    /// wrong) to a permanent state, because they are referenced now.
    pub fn make_persistent(mut self) {
        self.entry.take();
    }
}

impl Drop for PendingClusters {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            self.clusters_to_free.push(entry);
        }
    }
}

/// Entry in [`ClustersToFreeList`]: A range of clusters to be freed.
pub(super) struct ClustersToFreeEntry {
    /// First cluster in the range.
    first_cluster: HostCluster,

    /// Number of clusters in the range.
    count: ClusterCount,

    /// Whether these are metadata clusters (or data clusters).
    metadata: bool,
}

impl ClustersToFreeEntry {
    /// Create an entry for the given range of data clusters.
    pub fn data(first_cluster: HostCluster, count: ClusterCount) -> Self {
        ClustersToFreeEntry {
            first_cluster,
            count,
            metadata: false,
        }
    }

    /// Create an entry for the given range of metadata clusters.
    pub fn metadata(first_cluster: HostCluster, count: ClusterCount) -> Self {
        ClustersToFreeEntry {
            first_cluster,
            count,
            metadata: true,
        }
    }
}

/// Central facility for cluster allocation.
pub(super) struct Allocator<S: Storage> {
    /// Pass released data clusters to host discard only when explicitly enabled.
    pub(super) discard_passthrough: bool,
    /// Qcow2 metadata file.
    file: Arc<S>,

    /// Qcow2 refcount table.
    reftable: RefTable,

    /// Metadata clusters, including shared L2 tables, that data must never overwrite.
    metadata_clusters: BTreeSet<u64>,

    /// Old clusters are never allocated or physically discarded without a global ownership scan.
    allocation_start: HostCluster,

    /// The first free cluster index in the qcow2 file, to speed up allocation.
    first_free_cluster: HostCluster,

    /// Qcow2 image header.
    header: Arc<Header>,

    /// L2 and refblock caches with dependency management.
    caches: Arc<MetadataCaches<S>>,

    /// Clusters that are no longer referenced by image metadata, but not yet freed.
    ///
    /// Shared with [`Qcow2`].
    clusters_to_free: Arc<ClustersToFreeList>,
}

#[maybe_async]
impl<S: Storage + 'static, F: WrappedFormat<S> + 'static> Qcow2<S, F> {
    /// Return the central allocator instance.
    ///
    /// Returns an error for read-only images.
    async fn allocator(&self) -> io::Result<MutexGuard<'_, Allocator<S>>> {
        Ok(self
            .allocator
            .as_ref()
            .ok_or_else(|| io::Error::other("Image is read-only"))?
            .lock()
            .await)
    }

    /// Reject data that overlaps metadata or lacks the ownership required by its mapping.
    pub(super) async fn check_l2_entry(
        &self,
        l2: &L2Table,
        cluster: GuestCluster,
    ) -> io::Result<()> {
        if let Some(allocator) = &self.allocator {
            if !self.header.external_data_file() {
                let entry = l2.get(cluster.l2_index(self.header.cluster_bits()));
                if let Some((start, count)) = entry.allocation(self.header.cluster_bits(), false) {
                    let allocator = allocator.lock().await;
                    if allocator
                        .metadata_clusters
                        .range(start.0..start.0 + count.0)
                        .next()
                        .is_some()
                    {
                        return Err(invalid_data("QCOW2 data overlaps metadata"));
                    }
                    allocator
                        .check_refcount(start, count, entry.is_copied(), 1)
                        .await?;
                } else if entry.is_copied() {
                    return Err(invalid_data("Unallocated data cluster has COPIED bit set"));
                }
            }
        }
        Ok(())
    }

    /// Allocate one metadata cluster.
    ///
    /// Metadata clusters are allocated exclusively in the metadata (image) file.
    ///
    /// The returned guard frees the cluster when dropped, unless it is disarmed by referencing the
    /// cluster.
    pub(super) async fn allocate_meta_cluster(&self) -> io::Result<PendingClusters> {
        self.allocate_meta_clusters(ClusterCount(1)).await
    }

    /// Allocate multiple continuous metadata clusters.
    ///
    /// Useful e.g. for the L1 table or refcount table.
    ///
    /// The returned guard frees the clusters when dropped, unless it is disarmed by referencing
    /// the clusters.
    pub(super) async fn allocate_meta_clusters(
        &self,
        count: ClusterCount,
    ) -> io::Result<PendingClusters> {
        self.allocator()
            .await?
            .allocate_clusters(count, None, true)
            .await
    }

    /// Allocate one data clusters for the given guest cluster.
    ///
    /// Without an external data file, data clusters are allocated in the image file, just like
    /// metadata clusters.
    ///
    /// With an external data file, data clusters aren’t really allocated, but just put there at
    /// the same offset as their guest offset.  Their refcount is not tracked by the qcow2 metadata
    /// structures (which only cover the metadata (image) file).
    ///
    /// The returned guard frees the cluster when dropped, unless it is disarmed by referencing the
    /// cluster.  (With an external data file, freeing is a no-op.)
    pub(super) async fn allocate_data_cluster(
        &self,
        guest_cluster: GuestCluster,
    ) -> io::Result<PendingClusters> {
        if self.header.external_data_file() {
            let cluster = HostCluster(guest_cluster.0);
            Ok(self
                .clusters_to_free
                .pending_guard(ClustersToFreeEntry::data(cluster, ClusterCount(1))))
        } else {
            let mut allocator = self.allocator().await?;

            // Allocate clusters before setting up L2 entries
            self.caches.l2_depends_on_rb().await?;

            let allocation = allocator
                .allocate_clusters(ClusterCount(1), None, false)
                .await?;
            // Reacquire the direction write lock after incrementing the refcount: a concurrent
            // flush may have snapshotted the block before the increment. The direction need
            // not change; taking this lock orders publication after that flush has finished.
            self.caches.l2_depends_on_rb().await?;
            Ok(allocation)
        }
    }

    /// Allocate the data cluster with the given index.
    ///
    /// Without a `mandatory_host_cluster` given, this is the same as
    /// [`Qcow2::allocate_data_cluster()`].
    ///
    /// With a `mandatory_host_cluster` given, try to allocate that cluster.  If that is not
    /// possible because it is already allocated, return `Ok(None)`.
    pub(super) async fn allocate_data_cluster_at(
        &self,
        guest_cluster: GuestCluster,
        mandatory_host_cluster: Option<HostCluster>,
    ) -> io::Result<Option<PendingClusters>> {
        let Some(mandatory_host_cluster) = mandatory_host_cluster else {
            return self.allocate_data_cluster(guest_cluster).await.map(Some);
        };

        let allocated = if self.header.external_data_file() {
            HostCluster(guest_cluster.0) == mandatory_host_cluster
        } else {
            let mut allocator = self.allocator().await?;

            // Allocate clusters before setting up L2 entries
            self.caches.l2_depends_on_rb().await?;

            allocator
                .allocate_cluster_at(mandatory_host_cluster)
                .await?
        };

        let allocation = allocated.then(|| {
            self.clusters_to_free
                .pending_guard(ClustersToFreeEntry::data(
                    mandatory_host_cluster,
                    ClusterCount(1),
                ))
        });
        if allocation.is_some() && !self.header.external_data_file() {
            // As above, the write lock orders this increment after any concurrent flush.
            self.caches.l2_depends_on_rb().await?;
        }
        Ok(allocation)
    }

    /// Free all clusters in `self.clusters_to_free`.
    ///
    /// Best-effort operation, like [`Allocator::process_clusters_to_free()`].
    pub(super) async fn process_clusters_to_free(&self) {
        // Skip taking the allocator lock if there is nothing to do
        if self.clusters_to_free.is_empty() {
            return;
        }

        if let Ok(mut allocator) = self.allocator().await {
            allocator.process_clusters_to_free().await;
        }
    }
}

#[maybe_async]
impl<S: Storage> Allocator<S> {
    /// Create a new allocator for the given image file.
    pub async fn new(
        image: Arc<S>,
        header: Arc<Header>,
        caches: Arc<MetadataCaches<S>>,
        clusters_to_free: Arc<ClustersToFreeList>,
        l1: &RwLock<L1Table>,
    ) -> io::Result<Self> {
        let l1 = l1.read().await;
        let cb = header.cluster_bits();
        let rt_offset = header.reftable_offset();
        let rt_cluster = rt_offset
            .checked_cluster(cb)
            .ok_or_else(|| invalid_data(format!("Unaligned refcount table: {rt_offset}")))?;

        let reftable = RefTable::load(
            image.as_ref(),
            &header,
            rt_cluster,
            header.reftable_entries(),
        )
        .await?;

        let mut metadata_clusters = BTreeSet::new();
        for (start, count) in [
            (HostCluster(0), ClusterCount(1)),
            (l1.get_cluster().unwrap(), l1.cluster_count()),
            (rt_cluster, reftable.cluster_count()),
        ] {
            for cluster in start.0..start.0 + count.0 {
                if !metadata_clusters.insert(cluster) {
                    return Err(invalid_data("QCOW2 metadata overlaps"));
                }
            }
        }
        for index in 0..reftable.entries() {
            if let Some(offset) = reftable.get(index).refblock_offset() {
                if !metadata_clusters.insert(offset.cluster(cb).0) {
                    return Err(invalid_data("QCOW2 refcount block overlaps metadata"));
                }
            }
        }
        let mut l2_clusters = BTreeMap::new();
        for index in 0..l1.entries() {
            let entry = l1.get(index);
            if let Some(offset) = entry.l2_offset() {
                let cluster = offset.cluster(cb).0;
                if metadata_clusters.contains(&cluster) {
                    return Err(invalid_data("QCOW2 L2 table overlaps metadata"));
                }
                let (references, copied) = l2_clusters.entry(cluster).or_insert((0u64, false));
                *references += 1;
                *copied |= entry.is_copied();
            } else if entry.is_copied() {
                return Err(invalid_data("Unallocated L2 table has COPIED bit set"));
            }
        }
        metadata_clusters.extend(l2_clusters.keys());
        let allocator = Allocator {
            discard_passthrough: false,
            file: image,
            reftable,
            metadata_clusters,
            allocation_start: header.allocation_start(),
            first_free_cluster: header.allocation_start(),
            header,
            caches,
            clusters_to_free,
        };
        let file_clusters = allocator
            .file
            .size()?
            .div_ceil(allocator.header.cluster_size() as u64);
        if allocator
            .metadata_clusters
            .last()
            .is_some_and(|&cluster| cluster >= file_clusters)
        {
            return Err(invalid_data("QCOW2 metadata extends beyond the file"));
        }
        for &cluster in &allocator.metadata_clusters {
            allocator
                .check_refcount(HostCluster(cluster), ClusterCount(1), false, 1)
                .await?;
        }
        for (cluster, (references, copied)) in l2_clusters {
            if copied && references != 1 {
                return Err(invalid_data("Shared QCOW2 L2 table has COPIED bit set"));
            }
            allocator
                .check_refcount(HostCluster(cluster), ClusterCount(1), copied, references)
                .await?;
        }
        Ok(allocator)
    }

    /// Validate only the allocation being accessed, using the refblock cache.
    async fn check_refcount(
        &self,
        start: HostCluster,
        count: ClusterCount,
        copied: bool,
        references: u64,
    ) -> io::Result<()> {
        for cluster in start.0..start.0 + count.0 {
            let (rt_index, rb_index) = HostCluster(cluster).rt_rb_indices(self.header.rb_bits());
            let Some(offset) = self.reftable.get(rt_index).refblock_offset() else {
                return Err(invalid_data(
                    "Referenced QCOW2 cluster has no refcount block",
                ));
            };
            let rb = self
                .caches
                .rb_get_or_insert(offset.cluster(self.header.cluster_bits()))
                .await?;
            let refcount = rb.get(rb_index);
            if refcount < references || (copied && refcount != 1) {
                return Err(invalid_data("Invalid QCOW2 refcount or COPIED bit"));
            }
        }
        Ok(())
    }

    /// Free all clusters in `self.clusters_to_free` (i.e. decrement their refcount).
    ///
    /// Must not be called while allocating clusters: Freeing data clusters requires the refblock
    /// cache to depend on the L2 cache, which is the opposite of what allocating requires.
    ///
    /// Best-effort operation.  On error, the given clusters may be leaked, but no errors are ever
    /// returned (because there is no good way to handle such errors anyway).
    async fn process_clusters_to_free(&mut self) {
        let (metadata_clusters, mut data_clusters): (Vec<_>, Vec<_>) = self
            .clusters_to_free
            .take()
            .into_iter()
            .partition(|entry| entry.metadata);

        // The refcount structures only track allocations in the metadata file (the qcow2 file), so
        // when freeing data clusters with an external data file, nothing is to be done
        if self.header.external_data_file() {
            data_clusters.clear();
        }

        if metadata_clusters.is_empty() && data_clusters.is_empty() {
            return;
        }

        // Writes whose futures have been dropped may still be in flight to these clusters, and
        // must not be performed after the clusters have been reused.
        // For data clusters, that can be any cancelled guest write; for metadata clusters, it
        // could for example be a canceled L1 or reftable entry write, after which the table is
        // grown and the old one freed.
        // In any case, all of these clusters will be in the qcow2 (metadata) file, because data
        // clusters in external data files do not need this treatment.
        if let Err(err) = self.file.settle_writes().await {
            warn!("Leaking clusters; cannot settle writes: {err}");
            return;
        }

        if !metadata_clusters.is_empty() {
            let persist = match self.file.flush().await {
                Ok(()) => self.file.sync().await,
                Err(err) => Err(err),
            };
            if let Err(err) = persist {
                warn!("Leaking clusters; cannot persist metadata pointers: {err}");
                return;
            }
        }
        for entry in metadata_clusters {
            self.free_clusters(entry.first_cluster, entry.count, false)
                .await;
        }

        if data_clusters.is_empty() {
            return;
        }

        // Clear L2 entries before deallocating data clusters
        if let Err(err) = self.caches.rb_depends_on_l2().await {
            warn!("Leaking clusters; cannot set up cache dependency: {err}");
            return;
        }

        if self.discard_passthrough {
            // A host discard must never erase bytes still reachable through durable mappings.
            let persist = match self.caches.flush_l2().await {
                Ok(()) => self.file.sync().await,
                Err(err) => Err(err),
            };
            if let Err(err) = persist {
                warn!("Leaking clusters; cannot persist removed mappings: {err}");
                return;
            }
        }
        for entry in data_clusters {
            self.free_clusters(entry.first_cluster, entry.count, self.discard_passthrough)
                .await;
        }
    }

    /// Invaidate the refcount block cache.
    ///
    /// # Safety
    /// May cause image corruption, you must guarantee the on-disk state is consistent.
    pub async unsafe fn invalidate_rb_cache(&self) -> io::Result<()> {
        // Safe: Caller says so.
        unsafe { self.caches.invalidate_rb() }.await
    }

    /// Allocate clusters in the image file.
    ///
    /// `end_cluster` should only be used when allocating refblocks.  When reaching this cluster
    /// index, abort trying to allocate.  (This is used for allocating refblocks, to prevent
    /// infinite recursion and speed things up.)
    ///
    /// `metadata` specifies whether the clusters are to be used for metadata (true) or data
    /// (false), in order to create the right kind of [`ClustersToFreeEntry`] for the returned
    /// [`PendingClusters`] guard.  That returned guard frees the cluster when dropped, unless it
    /// is disarmed by referencing the cluster.
    async fn allocate_clusters(
        &mut self,
        count: ClusterCount,
        end_cluster: Option<HostCluster>,
        metadata: bool,
    ) -> io::Result<PendingClusters> {
        let mut index = self.first_free_cluster;
        loop {
            if end_cluster.is_some_and(|end| index >= end) {
                return Err(io::Error::other("Maximum cluster index reached"));
            }

            let alloc_count = self.allocate_clusters_at(index, count).await?;
            if alloc_count == count {
                if metadata {
                    self.metadata_clusters.extend(index.0..index.0 + count.0);
                }
                let to_free_entry = if metadata {
                    ClustersToFreeEntry::metadata(index, count)
                } else {
                    ClustersToFreeEntry::data(index, count)
                };
                return Ok(self.clusters_to_free.pending_guard(to_free_entry));
            }

            index += alloc_count + ClusterCount(1);
            if index.offset(self.header.cluster_bits()) > MAX_OFFSET {
                return Err(io::Error::other("Cannot grow qcow2 file any further"));
            }
        }
    }

    /// Allocate the given clusters in the image file.
    ///
    /// Allocate up to `count` unallocated clusters starting from `index`.  When encountering an
    /// already allocated cluster (or any other error), stop, and free the clusters that were just
    /// newly allocated.
    ///
    /// Returns the number of clusters that could be allocated (starting from `index`), which may
    /// be 0 if `index` has already been allocated.  Note again that in case this is less than
    /// `count`, those clusters will have been freed again already, so this is just a hint to
    /// callers that the cluster at `index + count` is already allocated.
    async fn allocate_clusters_at(
        &mut self,
        mut index: HostCluster,
        mut count: ClusterCount,
    ) -> io::Result<ClusterCount> {
        let start_index = index;

        while count > ClusterCount(0) {
            // Note that `ensure_rb()` in `allocate_cluster_at()` may allocate clusters (new
            // refblocks), and also a new refcount table.  This can interfere with us allocating a
            // large continuous region like so (A is our allocation, R is a refblock, imagine a
            // refblock covers four clusters):
            //
            // |AAAA| -- allocated four clusters need new refblock
            // |AAAA|R   | -- made refblock self-describing, but now allocation cannot go on
            //
            // This gets resolved by us retrying, and future refblocks using the region that has
            // now become free but already has refblocks to cover it:
            //
            // |    |RAAA| -- retry after refblock; need a new refblock again
            // |R   |RAAA|AAAA| -- the new refblock allocates itself in the region we abandoned
            //
            // However, eventually, the new refblocks will run into the new start of our allocation
            // again:
            //
            // |RRRR|RAAA|AAAA|AAAA|AAAA|AAAA| -- need new refblock
            // |RRRR|RAAA|AAAA|AAAA|AAAA|AAAA|R   | -- allocation cannot go on, again
            // |RRRR|R   |    |    |    |    |RAAA| -- another attempt
            // |RRRR|RRRR|R...|    |    |    |RAAA|AAAA|AAAA|AAAA|AAAA|...
            //
            // As you can see, the hole we leave behind gets larger each time.  So eventually, this
            // must converge.
            //
            // The same applies to the refcount table being allocated instead of just refblocks.

            let result = self.allocate_cluster_at(index).await;
            if !matches!(result, Ok(true)) {
                // Already allocated, or some real error occurred; free everything allocated so far.
                // Do not go through `self.clusters_to_free`: As described above, the freed range
                // must be available for allocation immediately, so that retrying converges.
                self.free_clusters(start_index, index - start_index, false)
                    .await;
                return result.map(|_| index - start_index);
            }

            count -= ClusterCount(1);
            index += ClusterCount(1);
        }

        Ok(index - start_index)
    }

    /// Allocate the given cluster in the image file.
    ///
    /// Return `Ok(true)` if allocation was successful, or `Ok(false)` if the cluster was already
    /// allocated before.
    async fn allocate_cluster_at(&mut self, index: HostCluster) -> io::Result<bool> {
        if index < self.allocation_start {
            return Ok(false);
        }
        if index.offset(self.header.cluster_bits()) > MAX_OFFSET {
            return Err(io::Error::other("Cannot grow qcow2 file any further"));
        }
        let rb_bits = self.header.rb_bits();
        let (rt_index, rb_index) = index.rt_rb_indices(rb_bits);

        let rb = self.ensure_rb(rt_index).await?;
        let mut rb = rb.lock_write().await;
        let can_allocate = rb.is_zero(rb_index);
        if can_allocate {
            rb.increment(rb_index)?;
        }

        // We now know this is allocated
        if index == self.first_free_cluster {
            self.first_free_cluster = index + ClusterCount(1);
        }

        Ok(can_allocate)
    }

    /// Get the refblock referenced by the given reftable index, if any.
    ///
    /// If there is no refblock for the given reftable index, return `Ok(None)`.
    async fn get_rb(&mut self, rt_index: usize) -> io::Result<Option<Arc<RefBlock>>> {
        self.header.write_if_modified(self.file.as_ref()).await?;
        if self.reftable.is_modified() {
            // Do not allocate through an entry whose earlier publication was interrupted.
            self.reftable.write(self.file.as_ref()).await?;
            self.file.flush().await?;
            self.file.sync().await?;
        }
        let rt_entry = self.reftable.get(rt_index);
        if let Some(rb_offset) = rt_entry.refblock_offset() {
            let cb = self.header.cluster_bits();
            let rb_cluster = rb_offset.checked_cluster(cb).ok_or_else(|| {
                invalid_data(format!("Unaligned refcount block with index {rt_index}; refcount table entry: {rt_entry:?}"))
            })?;

            self.caches.rb_get_or_insert(rb_cluster).await.map(Some)
        } else {
            Ok(None)
        }
    }

    /// Get a refblock for the given reftable index.
    ///
    /// If there already is a refblock at that index, return it.  Otherwise, create one and hook it
    /// up.
    async fn ensure_rb(&mut self, rt_index: usize) -> io::Result<Arc<RefBlock>> {
        if let Some(rb) = self.get_rb(rt_index).await? {
            return Ok(rb);
        }

        if !self.reftable.in_bounds(rt_index) {
            self.grow_reftable(rt_index).await?;
            // `grow_reftable` will allocate new refblocks, so check the index again
            if let Some(rb) = self.get_rb(rt_index).await? {
                return Ok(rb);
            }
        }

        let mut new_rb = RefBlock::new_cleared(self.file.as_ref(), &self.header)?;

        // This is the first cluster covered by the new refblock
        let rb_cluster = HostCluster::from_ref_indices(rt_index, 0, self.header.rb_bits());

        // Try to allocate a cluster in the already existing refcount structures.
        // By stopping looking for clusters at `rb_cluster`, we ensure that we will not land here
        // in this exact function again, trying to allocate the very same refblock (it is possible
        // we allocate one before the current one, though), and so prevent any possible infinite
        // recursion.
        let alloc_fut_or_result = self.allocate_clusters(ClusterCount(1), Some(rb_cluster), true);

        // Recursion is possible, though, so in async mode, any future must be boxed
        #[cfg(feature = "async")]
        let alloc_result = Box::pin(alloc_fut_or_result).await;
        // Whereas in sync mode, we now already have the result
        #[cfg(feature = "sync")]
        let alloc_result = alloc_fut_or_result;

        let new_rb_allocation = if let Ok(new_rb_allocation) = alloc_result {
            new_rb.set_cluster(new_rb_allocation.cluster());
            Some(new_rb_allocation)
        } else {
            // Place the refblock such that it covers itself.  Its refcount is stored only in
            // itself, so until it is referenced, there is nothing that could be leaked.
            let cluster = cmp::max(rb_cluster, self.allocation_start);
            new_rb.set_cluster(cluster);
            new_rb
                .lock_write()
                .await
                .increment(cluster.rb_index(self.header.rb_bits()))?;
            None
        };
        new_rb.write(self.file.as_ref()).await?;
        self.caches.flush_rb().await?;

        self.reftable
            .enter_refblock(rt_index, &new_rb, new_rb_allocation)?;
        self.metadata_clusters
            .insert(new_rb.get_cluster().unwrap().0);
        self.reftable.write(self.file.as_ref()).await?;

        let new_rb = Arc::new(new_rb);
        self.caches.rb_insert(Arc::clone(&new_rb)).await?;
        Ok(new_rb)
    }

    /// Create a new refcount table covering at least `at_least_index`.
    ///
    /// Create a new reftable of the required size, copy all existing refblock references into it,
    /// ensure it is refcounted itself (also creating new refblocks if necessary), and have the
    /// image header reference the new refcount table.
    async fn grow_reftable(&mut self, at_least_index: usize) -> io::Result<()> {
        let cb = self.header.cluster_bits();
        let rb_bits = self.header.rb_bits();
        let rb_entries = 1 << rb_bits;

        let mut new_rt = self.reftable.clone_and_grow(&self.header, at_least_index)?;
        let rt_clusters = ClusterCount::from_byte_size(new_rt.byte_size() as u64, cb);

        // Find free range
        let (mut rt_index, mut rb_index) = self.first_free_cluster.rt_rb_indices(rb_bits);
        let mut free_cluster_index: Option<HostCluster> = None;
        let mut free_cluster_count = ClusterCount(0);

        // Number of clusters required to allocate both the new reftable and all new refblocks.
        // Note that `clone_and_grow()` *guarantees* we can fit the final count in there.
        let mut required_clusters = rt_clusters;

        while free_cluster_count < required_clusters {
            // `clone_and_grow()` guarantees it can fit
            assert!(new_rt.in_bounds(rt_index));

            let rt_entry = new_rt.get(rt_index);
            if let Some(rb_offset) = rt_entry.refblock_offset() {
                let rb_cluster = rb_offset.checked_cluster(cb).ok_or_else(|| {
                    invalid_data(format!(
                        "Unaligned refcount block with index {rt_index}; refcount table entry: {rt_entry:?}"
                    ))
                })?;

                let rb = self.caches.rb_get_or_insert(rb_cluster).await?;
                for i in rb_index..rb_entries {
                    if rb.is_zero(i) {
                        let index = HostCluster::from_ref_indices(rt_index, i, rb_bits);
                        free_cluster_index.get_or_insert(index);
                        free_cluster_count += ClusterCount(1);

                        if free_cluster_count >= required_clusters {
                            break;
                        }
                    } else if free_cluster_index.is_some() {
                        free_cluster_index.take();
                        free_cluster_count = ClusterCount(0);
                        required_clusters = rt_clusters; // reset
                    }
                }
            } else {
                let start_index = HostCluster::from_ref_indices(rt_index, rb_index, rb_bits);
                free_cluster_index.get_or_insert(start_index);
                free_cluster_count += ClusterCount((rb_entries - rb_index) as u64);
                // Need to allocate this RB
                required_clusters += ClusterCount(1);
            }

            rb_index = 0;
            rt_index += 1;
        }

        let mut index = free_cluster_index.unwrap();
        let mut count = required_clusters;

        // Put refblocks first
        let rt_index_start = index.rt_index(rb_bits);
        let rt_index_end = (index + count).0.div_ceil(rb_entries as u64) as usize;

        let mut refblocks = Vec::<Arc<RefBlock>>::new();
        for rt_i in rt_index_start..rt_index_end {
            if let Some(rb_offset) = new_rt.get(rt_i).refblock_offset() {
                // Checked in the loop above
                let rb_cluster = rb_offset.checked_cluster(cb).unwrap();
                let rb = self.caches.rb_get_or_insert(rb_cluster).await?;
                refblocks.push(rb);
                continue;
            }

            let mut rb = RefBlock::new_cleared(self.file.as_ref(), &self.header)?;
            rb.set_cluster(index);
            new_rt.enter_refblock(rt_i, &rb, None)?;
            let rb = Arc::new(rb);
            self.caches.rb_insert(Arc::clone(&rb)).await?;
            refblocks.push(rb);
            index += ClusterCount(1);
            count -= ClusterCount(1);
        }

        assert!(count >= rt_clusters);
        new_rt.set_cluster(index);

        // Now set allocation information
        let start_index = free_cluster_index.unwrap();
        let end_index = index + rt_clusters;

        for index in start_index.0..end_index.0 {
            let index = HostCluster(index);
            let (rt_i, rb_i) = index.rt_rb_indices(rb_bits);

            // `refblocks[0]` is for `rt_index_start`
            let rb_vec_i = rt_i - rt_index_start;
            // Incrementing from 0 to 1 must succeed
            refblocks[rb_vec_i]
                .lock_write()
                .await
                .increment(rb_i)
                .unwrap();
        }

        // Any errors from here on may lead to leaked clusters if there are refblocks in
        // `refblocks` that are already part of the old reftable.
        // TODO: Try to clean that up, though it seems quite hard for little gain.
        self.caches.flush_rb().await?;
        new_rt.write(self.file.as_ref()).await?;

        self.file.flush().await?;
        self.file.sync().await?;
        let _header_lock = self.header.publication_lock.lock().await;
        self.header.set_reftable(&new_rt)?;
        let mut old_reftable = mem::replace(&mut self.reftable, new_rt);
        self.metadata_clusters
            .extend(refblocks.iter().map(|rb| rb.get_cluster().unwrap().0));
        self.metadata_clusters
            .extend(index.0..index.0 + rt_clusters.0);
        self.header
            .write_reftable_pointer(self.file.as_ref())
            .await?;

        // Must set new reftable before freeing the old reftable’s clusters
        if let Some(old_rt_cluster) = old_reftable.get_cluster() {
            let old_rt_size = old_reftable.cluster_count();
            old_reftable.unset_cluster();
            // Do not run `process_clusters_to_free()` here: We are in the middle of allocating
            // clusters, and that function would flip the L2-RB cache dependency. Our caller will
            // drain the list eventually.
            self.clusters_to_free
                .push(ClustersToFreeEntry::metadata(old_rt_cluster, old_rt_size));
        }

        Ok(())
    }

    /// Free clusters (i.e. decrement their refcount).
    ///
    /// Best-effort operation.  On error, the given clusters may be leaked, but no errors are ever
    /// returned (because there is no good way to handle such errors anyway).
    async fn free_clusters(&mut self, start: HostCluster, mut count: ClusterCount, discard: bool) {
        if count.0 == 0 {
            return;
        }

        self.first_free_cluster = cmp::min(
            self.first_free_cluster,
            cmp::max(start, self.allocation_start),
        );

        let rb_bits = self.header.rb_bits();
        let rb_entries = 1 << rb_bits;
        let (mut rt_index, mut rb_index) = start.rt_rb_indices(rb_bits);

        while count > ClusterCount(0) {
            let in_rb_count = cmp::min((rb_entries - rb_index) as u64, count.0) as usize;

            match self.get_rb(rt_index).await {
                Ok(Some(refblock)) => {
                    let mut rb = refblock.lock_write().await;
                    let end = rb_index + in_rb_count;
                    let mut i = rb_index;
                    while i < end {
                        if discard
                            && HostCluster::from_ref_indices(rt_index, i, rb_bits)
                                >= self.allocation_start
                            && refblock.get(i) == 1
                        {
                            let first = i;
                            while i < end && refblock.get(i) == 1 {
                                i += 1;
                            }
                            let offset = HostCluster::from_ref_indices(rt_index, first, rb_bits)
                                .offset(self.header.cluster_bits());
                            let length = ClusterCount((i - first) as u64)
                                .byte_size(self.header.cluster_bits());
                            // ponytail: Discard holds the allocator lock, serializing allocations.
                            // Use separate in-flight ownership if discard latency needs isolation.
                            // Release the refblock lock so concurrent cache flushes can finish.
                            drop(rb);
                            if let Err(err) = self.file.discard(offset.0, length).await {
                                warn!("Cannot reclaim data cluster at {offset:?}: {err}");
                            }
                            rb = refblock.lock_write().await;
                            for index in first..i {
                                rb.decrement(index).unwrap();
                                self.metadata_clusters.remove(
                                    &HostCluster::from_ref_indices(rt_index, index, rb_bits).0,
                                );
                            }
                        } else {
                            if let Err(err) = rb.decrement(i) {
                                event!(Level::WARN, "Failed to free cluster: {err}");
                            }
                            if refblock.get(i) == 0
                                && HostCluster::from_ref_indices(rt_index, i, rb_bits)
                                    >= self.allocation_start
                            {
                                self.metadata_clusters
                                    .remove(&HostCluster::from_ref_indices(rt_index, i, rb_bits).0);
                            }
                            i += 1;
                        }
                    }
                }

                Ok(None) => {
                    event!(
                        Level::WARN,
                        "Failed to free {in_rb_count} clusters: Not allocated"
                    )
                }
                Err(err) => event!(Level::WARN, "Failed to free {in_rb_count} clusters: {err}"),
            }

            count -= ClusterCount(in_rb_count as u64);
            rb_index = 0;
            rt_index += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::null::Null;

    /// Regression test for a bug in `Allocator::grow_reftable()`'s free-space search loop: when it
    /// hit a reftable index that had no refblock at all (i.e. a range that has never been
    /// allocated), it `continue`d without advancing `rt_index` (the increment happened only at the
    /// bottom of the `while` loop, which the `continue` skipped). If a single iteration wasn't
    /// enough to satisfy `required_clusters` (which happens once the *total* size of the freshly
    /// grown reftable reaches or exceeds one refblock's cluster coverage), the loop revisited the
    /// very same unmapped index again and again, adding its whole refblock-sized range to the
    /// free-space count each time. This inflated the apparent free space far beyond what was
    /// actually free starting at that index, so the subsequent "mark allocated" step walked past
    /// the single truly free refblock-range and right into the next reftable index -- which can be
    /// a real, already-in-use refblock -- and incremented its refcounts without ever checking they
    /// were zero. That silently claimed an already-allocated cluster for the new reftable
    /// structure.
    #[maybe_async::test(feature = "sync", async(feature = "async", tokio::test))]
    async fn test_grow_reftable_keeps_in_use_refblock() {
        // Minimal cluster size and maximal refcount width shrink one refblock's cluster coverage
        // (and also one reftable cluster's entry count) down to 64, so we don't need a huge image
        // to reach "new reftable total size >= one refblock's coverage".
        let cluster_bits = 9u32; // 512-byte clusters
        let refcount_order = 6u32; // 64-bit refcounts
        let header = Arc::new(Header::new(cluster_bits, refcount_order, None, None, None));
        let rb_bits = header.rb_bits();
        let rb_entries = header.rb_entries();
        assert_eq!(rb_bits, 6);
        assert_eq!(rb_entries, 64);

        let null = Arc::new(Null::new(1 << 30));
        let caches = Arc::new(MetadataCaches::new(&null, &header, 128, 32));

        // We will create two refblocks, one at RT index 4093 (cluster 261952), the other at RT
        // index 4095 (cluster 262080), the first one completely set (all refcounts 1), the second
        // one only having its first two entries set (to 1).
        // Therefore:
        // - Clusters 261952..=262015 are occupied
        // - Clusters 262016..=262079 are free
        // - Clusters 262080..=262081 are occupied
        // - Rest is free
        //
        // The reftable has 4096 entries (to cover everything up to index 4095), thus would need 64
        // clusters if it were stored anywhere. We ask it to grow to cover index 4096, which
        // `clone_and_grow()` rounds up to full clusters, i.e. 4160 entries, so 65 clusters, which
        // does not fit into the 64-cluster long 262016..=262079 range. If we are to put it
        // at 262082..=262146, then that would go beyond the range of refblock B (262080..=262143),
        // so we also need a refblock for this range, at RT index 4096. The reftable growth
        // algorithm puts the new refblocks and the reftable together, so it goes into cluster
        // 262082, and the reftable starts at cluster 262083 (range 262083..=262147).

        // RB_A: a fully-used refblock at rt_index 4093, where the free-space search starts. It has
        // no free clusters, so the search legitimately advances to rt_index 4094.
        let rt_index_a = 4093usize;
        let rb_a_cluster = HostCluster((rt_index_a * rb_entries) as u64);
        let mut rb_a = RefBlock::new_cleared(null.as_ref(), &header).unwrap();
        rb_a.set_cluster(rb_a_cluster);
        {
            let mut g = rb_a.lock_write().await;
            for i in 0..rb_entries {
                g.increment(i).unwrap();
            }
        }
        let rb_a = Arc::new(rb_a);
        caches.rb_insert(Arc::clone(&rb_a)).await.unwrap();

        // rt_index 4094 intentionally has no refblock at all: it is a genuinely unmapped, fully
        // free range.

        // RB_B: the "victim" refblock at rt_index 4095, representing clusters that are already
        // genuinely allocated (e.g. real guest data/metadata clusters elsewhere in the image).
        let rt_index_b = 4095usize;
        let rb_b_cluster = HostCluster((rt_index_b * rb_entries) as u64);
        let mut rb_b = RefBlock::new_cleared(null.as_ref(), &header).unwrap();
        rb_b.set_cluster(rb_b_cluster);
        {
            let mut g = rb_b.lock_write().await;
            g.increment(0).unwrap();
            g.increment(1).unwrap();
        }
        let rb_b = Arc::new(rb_b);
        caches.rb_insert(Arc::clone(&rb_b)).await.unwrap();

        // Build the (old) reftable: entries up to (and including) rt_index_b, with only
        // rt_index_a and rt_index_b actually mapped to a refblock.
        let mut data = vec![RefTableEntry::default(); rt_index_b + 1];
        data[rt_index_a] = <RefTableEntry as TableEntry>::try_from_plain(
            rb_a_cluster.offset(cluster_bits).0,
            &header,
        )
        .unwrap();
        data[rt_index_b] = <RefTableEntry as TableEntry>::try_from_plain(
            rb_b_cluster.offset(cluster_bits).0,
            &header,
        )
        .unwrap();
        let old_reftable = RefTable::from_data(data.into_boxed_slice(), &header);

        let mut allocator = Allocator {
            discard_passthrough: false,
            file: Arc::clone(&null),
            reftable: old_reftable,
            metadata_clusters: BTreeSet::new(),
            allocation_start: HostCluster(0),
            first_free_cluster: rb_a_cluster,
            header: Arc::clone(&header),
            caches: Arc::clone(&caches),
            clusters_to_free: Arc::new(ClustersToFreeList::default()),
        };

        // Trigger reftable growth just one index beyond the current bound.
        allocator.grow_reftable(rt_index_b + 1).await.unwrap();

        // RB_B's clusters were already allocated (refcount 1 each) before the grow, and must
        // remain untouched by this unrelated reftable-growth operation.
        assert_eq!(
            rb_b.get(0),
            1,
            "cluster already in use had its refcount corrupted by grow_reftable()"
        );
        assert_eq!(
            rb_b.get(1),
            1,
            "cluster already in use had its refcount corrupted by grow_reftable()"
        );

        // Also verify the reftable is where it is expected, three clusters after the start of what
        // refblock B describes (the first cluster is B itself, the second is marked as allocated
        // just like so, and the third is the new refblock at RT index 4096, allocated because the
        // reftable goes across two refblocks).
        assert_eq!(
            allocator.reftable.get_cluster(),
            Some(HostCluster((rt_index_b * rb_entries + 3) as u64)),
            "reftable should be placed after refblock B"
        );
    }
    #[maybe_async::test(feature = "sync", async(feature = "async", tokio::test))]
    async fn allocation_beyond_maximum_offset_fails_before_mutation() -> io::Result<()> {
        use crate::test::mem_storage::{create_image, MemStorageState};

        let state = Arc::new(MemStorageState::default());
        let image = create_image(&state, 65536).await;
        image.flush().await?;
        let before = state.data.lock().clone();
        let index = MAX_OFFSET.cluster(image.header.cluster_bits()) + ClusterCount(1);
        let result = image.allocator().await?.allocate_cluster_at(index).await;
        assert!(result.is_err());
        assert_eq!(*state.data.lock(), before);
        Ok(())
    }

    #[maybe_async::test(feature = "sync", async(feature = "async", tokio::test))]
    async fn missing_tail_refblock_is_created_beyond_original_file() -> io::Result<()> {
        use crate::test::mem_storage::{create_image, MemStorage, MemStorageState};

        let state = Arc::new(MemStorageState::default());
        let image = create_image(&state, 65536).await;
        image.flush().await?;
        drop(image);
        state.data.lock().resize(300 * 512, 0x5a);
        let image = FormatAccess::new(
            Qcow2::<MemStorage>::open_image(MemStorage::new(Arc::clone(&state), false), true)
                .await?,
        );
        image.write(&[0x77; 512][..], 0).await?;
        image.flush().await?;
        let reftable = state.read_u64(48);
        assert!(state.read_u64(reftable + 8) >= 300 * 512);
        assert_eq!(&state.data.lock()[256 * 512..257 * 512], &[0x5a; 512]);
        Ok(())
    }

    #[cfg(feature = "async")]
    #[tokio::test]
    async fn cancelled_unpublished_reftable_keeps_metadata_protection() -> io::Result<()> {
        use crate::test::mem_storage::{create_image, poll_once, MemStorageState};
        use std::sync::atomic::Ordering;

        let state = Arc::new(MemStorageState::default());
        let image = create_image(&state, 65536).await;
        let mut allocator = image.allocator().await?;
        let before = allocator.metadata_clusters.clone();
        let offset = (1u64 << image.header.rb_bits()) << image.header.cluster_bits();
        *state.hold_range.lock() = Some(offset..offset + 512);
        state.hold_writes.store(true, Ordering::Relaxed);
        let mut grow = Box::pin(allocator.grow_reftable(32768));
        assert!(poll_once(grow.as_mut()).is_pending());
        assert_eq!(state.held.lock().len(), 1);
        drop(grow);
        assert_eq!(allocator.metadata_clusters, before);
        state.hold_writes.store(false, Ordering::Relaxed);
        image.metadata.settle_writes().await?;
        Ok(())
    }

    #[cfg(feature = "async")]
    #[tokio::test]
    async fn interrupted_refcount_publication_can_be_retried() -> io::Result<()> {
        use crate::test::mem_storage::{create_image, poll_once, MemStorage, MemStorageState};
        use std::sync::atomic::Ordering;
        for cancelled in [false, true] {
            for grow_table in [false, true] {
                let state = Arc::new(MemStorageState::default());
                let qcow2 = create_image(&state, 65536).await;
                {
                    let mut allocator = qcow2.allocator().await?;
                    let index = if grow_table {
                        allocator.reftable.entries()
                    } else {
                        1
                    };
                    let target = if grow_table {
                        0
                    } else {
                        allocator.reftable.get_offset().unwrap().0
                    };
                    if cancelled {
                        *state.hold_range.lock() = Some(target..target + 1);
                        state.hold_writes.store(true, Ordering::Relaxed);
                        let mut allocation = Box::pin(allocator.ensure_rb(index));
                        assert!(poll_once(allocation.as_mut()).is_pending());
                        assert_eq!(state.held.lock().len(), 1);
                        drop(allocation);
                        state.hold_writes.store(false, Ordering::Relaxed);
                    } else {
                        *state.fail_write_offset.lock() = Some(target);
                        assert!(allocator.ensure_rb(index).await.is_err());
                    }
                    allocator.ensure_rb(index).await?;
                }
                qcow2.flush().await?;
                qcow2.sync().await?;
                assert!(state.held.lock().is_empty());
                let reopened =
                    Qcow2::<MemStorage>::builder(MemStorage::new(Arc::clone(&state), false))
                        .write(true)
                        .open(crate::DenyImplicitOpenGate::default())
                        .await?;
                drop(reopened);
            }
        }
        Ok(())
    }
}
