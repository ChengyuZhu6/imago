//! Tests for requests whose futures are dropped while the storage still has them in flight, and
//! for requests racing each other.
//!
//! Dropping a future does not necessarily stop the I/O it has issued (e.g. with io_uring, the
//! kernel will still perform it), so such requests may complete at any later point.

use super::*;
use crate::test::mem_storage::{MemStorage, MemStorageState};
use crate::{DenyImplicitOpenGate, Mapping};
use futures::FutureExt;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

/// Create a 512-byte-cluster image of the given size on a [`MemStorage`] with the given state.
async fn create_image(state: &Arc<MemStorageState>, size: u64) -> FormatAccess<MemStorage> {
    let qcow2 = Qcow2::<MemStorage>::create_builder(MemStorage::new(Arc::clone(state), false))
        .cluster_size(512)
        .size(size)
        .create_open(DenyImplicitOpenGate::default(), |image| {
            Ok(Qcow2::<MemStorage>::builder(image)
                .backing(None)
                .write(true))
        })
        .await
        .unwrap();

    FormatAccess::new(qcow2)
}

/// Return the host offset `offset` is mapped to; panic if it is not mapped to raw data.
async fn host_offset(image: &FormatAccess<MemStorage>, offset: u64) -> u64 {
    match image.get_mapping(offset, 1).await.unwrap().0 {
        Mapping::Raw { offset, .. } => offset,
        mapping => panic!("Expected raw data mapping at {offset:#x}, got {mapping:?}"),
    }
}

/// A write whose future is dropped while it is still in flight must not overwrite data in a
/// cluster that has been freed (by discarding it) and reallocated in the meantime.
///
/// `discard_to_zero()` takes a mutable reference so no concurrent request can hold a mapping to
/// the discarded cluster, but that does not cover requests whose futures have been dropped.
#[tokio::test]
async fn test_dropped_write_vs_discard_and_realloc() {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0
    image.write(&[0x11u8; 512][..], 0).await.unwrap();
    let freed_host_offset = host_offset(&image, 0).await;

    // Issue a write to guest cluster 0, and drop its future while it is still in flight
    state.hold_writes.store(true, Ordering::Relaxed);
    assert!(image.write(&[0x22u8; 512][..], 0).now_or_never().is_none());
    assert_eq!(state.held.lock().len(), 1);
    state.hold_writes.store(false, Ordering::Relaxed);

    // Free guest cluster 0’s host cluster
    image.discard_to_zero(0, 512).await.unwrap();

    // Allocate guest cluster 1, which must reuse that host cluster for this test to be meaningful
    let new_data = [0x33u8; 512];
    image.write(&new_data[..], 512).await.unwrap();
    assert_eq!(host_offset(&image, 512).await, freed_host_offset);

    // Now the dropped write completes (unless it has already been settled before)
    state.complete_held_writes();

    let mut buf = [0u8; 512];
    image.read(&mut buf[..], 512).await.unwrap();
    assert!(
        buf == new_data,
        "Expected {:#04x} bytes, read {:#04x} bytes",
        new_data[0],
        buf[0],
    );
}

/// A metadata table entry write whose future is dropped while it is still in flight must not
/// overwrite data in a cluster that has been freed (by replacing the table) and reallocated in the
/// meantime.
///
/// Here, the table is the L1 table: Dropping a guest write while its L1 entry write is in flight
/// releases the L1 table lock, so growing the image can then replace the L1 table, freeing the old
/// one.
#[tokio::test]
async fn test_dropped_l1_entry_write_vs_l1_growth_and_realloc() {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 64 * 1024).await;

    // L1 table offset from the image header
    let l1_offset = u64::from_be_bytes(state.data.lock()[40..48].try_into().unwrap());
    assert_ne!(l1_offset, 0);

    // Issue a write to guest cluster 0, which allocates an L2 table, and drop its future while its
    // L1 entry write is still in flight
    *state.hold_range.lock() = Some(l1_offset..(l1_offset + 512));
    state.hold_writes.store(true, Ordering::Relaxed);
    assert!(image.write(&[0x22u8; 512][..], 0).now_or_never().is_none());
    assert_eq!(state.held.lock().len(), 1);
    state.hold_writes.store(false, Ordering::Relaxed);
    *state.hold_range.lock() = None;

    // Grow the L1 table beyond its first cluster (64 entries of 32 KiB each), freeing the old one
    image
        .resize(4 * 1024 * 1024, PreallocateMode::None)
        .await
        .unwrap();

    // Allocate guest cluster 1 (whose L2 table exists already), which must reuse the old L1
    // table’s cluster for this test to be meaningful
    let new_data = [0x33u8; 512];
    image.write(&new_data[..], 512).await.unwrap();
    assert_eq!(host_offset(&image, 512).await, l1_offset);

    // Now the dropped L1 entry write completes (unless it has already been settled before)
    state.complete_held_writes();

    let mut buf = [0u8; 512];
    image.read(&mut buf[..], 512).await.unwrap();
    assert!(
        buf == new_data,
        "Expected {:#04x} bytes, read {:#04x} bytes",
        new_data[0],
        buf[0],
    );
}

/// Return the cluster-aligned host offset (assuming a cluster size of 512) of the first held
/// write, which must exist.
fn first_held_cluster(state: &MemStorageState) -> u64 {
    state.held.lock().first().expect("Expected a held write").0 & !511
}

/// If a write allocating a new data cluster is cancelled while copying data into it (COW), the
/// cluster must be freed, not leaked.
#[tokio::test]
async fn test_cancelled_cow_frees_cluster() {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0 (so the L2 table exists)
    image.write(&[0x11u8; 512][..], 0).await.unwrap();

    // Partially write guest cluster 1, so the rest of it must be COW-ed into the new cluster, and
    // drop the future while that write is in flight
    state.hold_writes.store(true, Ordering::Relaxed);
    assert!(image
        .write(&[0x22u8; 256][..], 512)
        .now_or_never()
        .is_none());
    state.hold_writes.store(false, Ordering::Relaxed);
    let cancelled_cluster = first_held_cluster(&state);

    // Guest cluster 1 must not be mapped
    let mapping = image.get_mapping(512, 512).await.unwrap().0;
    assert!(
        !matches!(mapping, Mapping::Raw { .. }),
        "Cancelled write left a mapping: {mapping:?}"
    );

    // Flushing frees the clusters from the cancelled write (after settling its writes)
    image.flush().await.unwrap();

    // So the next allocation can reuse it
    image.write(&[0x33u8; 512][..], 1024).await.unwrap();
    assert_eq!(host_offset(&image, 1024).await, cancelled_cluster);
}

/// If a write allocating a new data cluster fails while copying data into it (COW), the cluster
/// must be freed, not leaked.
#[tokio::test]
async fn test_failed_cow_frees_cluster() {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0 (so the L2 table exists)
    image.write(&[0x11u8; 512][..], 0).await.unwrap();

    // Partially write guest cluster 1, so the rest of it must be COW-ed into the new cluster, and
    // let that write fail
    state.fail_next_write.store(true, Ordering::Relaxed);
    image.write(&[0x22u8; 256][..], 512).await.unwrap_err();
    let failed_cluster = {
        let failed = state.failed.lock();
        assert_eq!(failed.len(), 1, "Expected exactly one failed write");
        failed[0] & !511
    };

    // The failed write has freed the cluster, so the next allocation can reuse it
    image.write(&[0x33u8; 512][..], 1024).await.unwrap();
    assert_eq!(host_offset(&image, 1024).await, failed_cluster);
}

/// Open the image on a [`MemStorage`] with the given state.
async fn open_image(state: &Arc<MemStorageState>) -> FormatAccess<MemStorage> {
    let qcow2 = Qcow2::<MemStorage>::builder(MemStorage::new(Arc::clone(state), false))
        .backing(None)
        .write(true)
        .open(DenyImplicitOpenGate::default())
        .await
        .unwrap();

    FormatAccess::new(qcow2)
}

/// Read a big-endian 64-bit value from the storage.
fn read_u64(state: &MemStorageState, offset: u64) -> u64 {
    let data = state.data.lock();
    let offset = offset as usize;
    u64::from_be_bytes(data[offset..offset + 8].try_into().unwrap())
}

/// Create a 512-byte-cluster image where the guest cluster at `guest_offset` is a compressed
/// cluster containing `data`. Return the image and the compressed data's host offset.
///
/// imago cannot write compressed clusters, so put the compressed data and the compressed L2 entry
/// directly into the image file.
async fn create_compressed_image(
    state: &Arc<MemStorageState>,
    guest_offset: u64,
    data: &[u8; 512],
) -> (FormatAccess<MemStorage>, u64) {
    let image = create_image(state, 64 * 1024).await;

    // Allocate a host cluster
    image.write(&[0x11u8; 512][..], guest_offset).await.unwrap();
    let compressed_host_offset = host_offset(&image, guest_offset).await;
    image.flush().await.unwrap();
    drop(image);

    // Turn the guest cluster into a compressed cluster: Put compressed data into its host cluster,
    // and replace its L2 entry by a compressed cluster descriptor. With 512-byte clusters, the
    // descriptor has 61 offset bits, followed by the number of additional sectors (0 here).
    let compressed = miniz_oxide::deflate::compress_to_vec(data, 6);
    assert!(compressed.len() <= 512);
    state.write(compressed_host_offset, &compressed);

    let l1_offset = read_u64(state, 40);
    let l2_offset = read_u64(state, l1_offset) & 0x00ff_ffff_ffff_fe00;
    let l2_entry = (1u64 << 62) | compressed_host_offset;
    state.write(l2_offset + 8, &l2_entry.to_be_bytes());

    let image = open_image(state).await;
    let mut buf = [0u8; 512];

    // Check that it’s a compressed cluster
    let mapping = image.get_mapping(guest_offset, 512).await.unwrap();
    assert!(matches!(mapping.0, Mapping::Special { .. }));
    assert_eq!(mapping.1, 512);

    // And verify the content
    image.read(&mut buf[..], guest_offset).await.unwrap();
    assert!(buf == *data, "Compressed cluster not read back correctly");

    (image, compressed_host_offset)
}

/// Reading a compressed cluster while a concurrent write replaces it (freeing the compressed data)
/// must not return data from another cluster that has reused the freed host cluster.
#[tokio::test]
async fn test_compressed_read_vs_cow() {
    // The offset of the cluster where everything happens
    let guest_offset = 512;

    let state = Arc::new(MemStorageState::default());
    let data = [0x44u8; 512];
    let (image, compressed_host_offset) =
        create_compressed_image(&state, guest_offset, &data).await;
    let mut buf = [0u8; 512];

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // Start reading the compressed cluster, keeping the read of the compressed data pending
    state.hold_reads.store(true, Ordering::Relaxed);
    let mut read_buf = [0u8; 512];
    let mut read = Box::pin(image.read(&mut read_buf[..], guest_offset));
    assert!(read.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*state.held_reads.lock(), [compressed_host_offset]);
    state.hold_reads.store(false, Ordering::Relaxed);

    // Concurrently overwrite guest cluster 1, replacing the compressed mapping, which frees the
    // compressed data’s host cluster
    let mut cow_write = Box::pin(image.write(&[0x55u8; 512][..], guest_offset));
    if cow_write.as_mut().poll(&mut cx).is_ready() {
        // The write did not wait for the read, so the freed host cluster can now be reused
        image.write(&[0x66u8; 512][..], 1024).await.unwrap();
        assert_eq!(host_offset(&image, 1024).await, compressed_host_offset);
    }

    // Let the read of the compressed data complete
    state.release_reads.store(true, Ordering::Relaxed);
    let Poll::Ready(result) = read.as_mut().poll(&mut cx) else {
        panic!("Read did not complete");
    };
    result.unwrap();
    drop(read);
    assert!(
        read_buf == data,
        "Expected {:#04x} bytes, read {:#04x} bytes",
        data[0],
        read_buf[0],
    );

    cow_write.await.unwrap();
    image.read(&mut buf[..], guest_offset).await.unwrap();
    assert!(buf == [0x55u8; 512], "COW write not visible");
}

/// If a concurrent write replaces a compressed cluster between `get_mapping()` returning a special
/// mapping and reading it via `readv_special()`, the read must return the new data (and not fail
/// because the range is no longer special).
#[tokio::test]
async fn test_compressed_read_vs_mapping_change() {
    let guest_offset = 512;

    let state = Arc::new(MemStorageState::default());
    let (image, _) = create_compressed_image(&state, guest_offset, &[0x44u8; 512]).await;

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // Partially overwrite guest cluster 1, so the compressed data must be COW-ed; keep that write
    // pending on a read while it holds the L2 table’s write lock (the first read it does while
    // holding it is for allocating the new cluster, i.e. loading a refblock)
    state.hold_reads.store(true, Ordering::Relaxed);
    let mut cow_write = Box::pin(image.write(&[0x55u8; 256][..], guest_offset));
    assert!(crate::test::mem_storage::poll_once(cow_write.as_mut()).is_pending());
    assert!(!state.held_reads.lock().is_empty());
    state.hold_reads.store(false, Ordering::Relaxed);

    // Start reading guest cluster 1: `get_mapping()` returns a special mapping, then reading it
    // must wait for the write
    let mut read_buf = [0u8; 512];
    let mut read = Box::pin(image.read(&mut read_buf[..], guest_offset));
    assert!(read.as_mut().poll(&mut cx).is_pending());

    // Let the write complete, replacing the compressed mapping
    state.release_reads.store(true, Ordering::Relaxed);
    let Poll::Ready(result) = crate::test::mem_storage::poll_once(cow_write.as_mut()) else {
        panic!("Write did not complete");
    };
    result.unwrap();

    // The read must see the new mapping and data
    read.await.unwrap();
    assert!(
        read_buf[..256] == [0x55u8; 256] && read_buf[256..] == [0x44u8; 256],
        "Expected new data (0x55, then 0x44), read {:#04x}, then {:#04x}",
        read_buf[0],
        read_buf[256],
    );
}

/// While a write that allocates a cluster is in flight, reads of that guest cluster must not see
/// what the cluster held before.
///
/// Here, the cluster had held another guest cluster’s data, was freed by a discard, and is reused.
#[tokio::test]
async fn test_read_during_write_to_reused_cluster() {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0, then free its host cluster
    image.write(&[0x11u8; 512][..], 0).await.unwrap();
    let freed_host_offset = host_offset(&image, 0).await;
    image.discard_to_zero(0, 512).await.unwrap();

    // The freed host cluster still holds the old data
    assert_eq!(state.data.lock()[freed_host_offset as usize], 0x11);

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // Fully overwrite guest cluster 1, which must reuse that host cluster for this test to be
    // meaningful, and keep the data write in flight
    *state.hold_range.lock() = Some(freed_host_offset..(freed_host_offset + 512));
    state.delay_writes.store(true, Ordering::Relaxed);
    let mut write = Box::pin(image.write(&[0x22u8; 512][..], 512));
    assert!(write.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*state.delayed_writes.lock(), [freed_host_offset]);
    state.delay_writes.store(false, Ordering::Relaxed);
    *state.hold_range.lock() = None;

    // Until the write is done, guest cluster 1 must read as before, i.e. as zeroes
    let mut buf = [0xffu8; 512];
    image.read(&mut buf[..], 512).await.unwrap();
    assert!(
        buf == [0u8; 512],
        "Expected zeroes, read {:#04x} bytes",
        buf[0],
    );

    // Let the write complete; it must have landed in the reused host cluster, which is now also
    // what guest cluster 1 maps to
    state.release_writes.store(true, Ordering::Relaxed);
    let Poll::Ready(result) = write.as_mut().poll(&mut cx) else {
        panic!("Write did not complete");
    };
    result.unwrap();
    drop(write);

    assert_eq!(host_offset(&image, 512).await, freed_host_offset);
    let freed_host_offset = freed_host_offset as usize;
    {
        let data = state.data.lock();
        assert!(
            data[freed_host_offset..(freed_host_offset + 512)] == [0x22u8; 512],
            "Write did not land in the reused host cluster, its first byte is {:#04x}",
            data[freed_host_offset],
        );
    }

    // So reading guest cluster 1 must now show the new data
    let mut buf = [0u8; 512];
    image.read(&mut buf[..], 512).await.unwrap();
    assert!(
        buf == [0x22u8; 512],
        "Expected {:#04x} bytes, read {:#04x} bytes",
        0x22,
        buf[0],
    );
}

/// While a write to a zeroed cluster that has retained its allocation is in flight, reads of that
/// guest cluster must not see the data from before it was zeroed.
#[tokio::test]
async fn test_read_during_write_to_zeroed_cluster() {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0, then zero it (which retains the allocation)
    image.write(&[0x11u8; 512][..], 0).await.unwrap();
    let retained_host_offset = host_offset(&image, 0).await;
    image.write_zeroes(0, 512).await.unwrap();

    // The host cluster keeps its allocation and its old content; only its mapping reads as zeroes
    assert_eq!(state.data.lock()[retained_host_offset as usize], 0x11);

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // Fully overwrite guest cluster 0, which must reuse the retained host cluster for this test to
    // be meaningful, and keep the data write in flight
    *state.hold_range.lock() = Some(retained_host_offset..(retained_host_offset + 512));
    state.delay_writes.store(true, Ordering::Relaxed);
    let mut write = Box::pin(image.write(&[0x22u8; 512][..], 0));
    assert!(write.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*state.delayed_writes.lock(), [retained_host_offset]);
    state.delay_writes.store(false, Ordering::Relaxed);
    *state.hold_range.lock() = None;

    // Until the write is done, guest cluster 0 must read as before, i.e. as zeroes
    let mut buf = [0xffu8; 512];
    image.read(&mut buf[..], 0).await.unwrap();
    assert!(
        buf == [0u8; 512],
        "Expected zeroes, read {:#04x} bytes",
        buf[0],
    );

    // Let the write complete; it must have landed in the retained host cluster, which guest
    // cluster 0 must still map to
    state.release_writes.store(true, Ordering::Relaxed);
    let Poll::Ready(result) = write.as_mut().poll(&mut cx) else {
        panic!("Write did not complete");
    };
    result.unwrap();
    drop(write);

    assert_eq!(host_offset(&image, 0).await, retained_host_offset);
    let retained_host_offset = retained_host_offset as usize;
    {
        let data = state.data.lock();
        assert!(
            data[retained_host_offset..(retained_host_offset + 512)] == [0x22u8; 512],
            "Write did not land in the retained host cluster, its first byte is {:#04x}",
            data[retained_host_offset],
        );
    }

    // So reading guest cluster 0 must now show the new data
    let mut buf = [0u8; 512];
    image.read(&mut buf[..], 0).await.unwrap();
    assert!(
        buf == [0x22u8; 512],
        "Expected {:#04x} bytes, read {:#04x} bytes",
        0x22,
        buf[0],
    );
}

/// If the data write of a write that allocates a cluster fails, the guest cluster must keep its
/// previous mapping, and the new cluster must be freed.
#[tokio::test]
async fn test_failed_write_keeps_mapping() {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0 (so the L2 table exists)
    image.write(&[0x11u8; 512][..], 0).await.unwrap();

    // Fully overwrite guest cluster 1, and let the data write fail
    state.fail_next_write.store(true, Ordering::Relaxed);
    image.write(&[0x22u8; 512][..], 512).await.unwrap_err();
    let failed_cluster = {
        let failed = state.failed.lock();
        assert_eq!(failed.len(), 1, "Expected exactly one failed write");
        failed[0] & !511
    };

    // Guest cluster 1 must not be mapped
    if let Mapping::Raw { offset, .. } = image.get_mapping(512, 512).await.unwrap().0 {
        panic!("Failed write left a mapping to host offset {offset:#x}");
    }

    // Flushing frees the cluster from the failed write, so the next allocation can reuse it
    image.flush().await.unwrap();
    image.write(&[0x33u8; 512][..], 1024).await.unwrap();
    assert_eq!(host_offset(&image, 1024).await, failed_cluster);
}

/// If a write that allocates a cluster is dropped while its data write is in flight, the guest
/// cluster must keep its previous mapping, and the new cluster must be freed.
#[tokio::test]
async fn test_dropped_write_keeps_mapping() {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0 (so the L2 table exists)
    image.write(&[0x11u8; 512][..], 0).await.unwrap();

    // Fully overwrite guest cluster 1, and drop the future while the data write is in flight
    state.hold_writes.store(true, Ordering::Relaxed);
    assert!(image
        .write(&[0x22u8; 512][..], 512)
        .now_or_never()
        .is_none());
    state.hold_writes.store(false, Ordering::Relaxed);
    let dropped_cluster = first_held_cluster(&state);

    // Guest cluster 1 must not be mapped
    if let Mapping::Raw { offset, .. } = image.get_mapping(512, 512).await.unwrap().0 {
        panic!("Dropped write left a mapping to host offset {offset:#x}");
    }

    // Flushing frees the cluster from the dropped write (after settling its writes), so the next
    // allocation can reuse it
    image.flush().await.unwrap();
    image.write(&[0x33u8; 512][..], 1024).await.unwrap();
    assert_eq!(host_offset(&image, 1024).await, dropped_cluster);
}

/// Two concurrent writes into different parts of the same unallocated cluster must both end up in
/// it.
#[tokio::test]
async fn test_concurrent_writes_to_unallocated_cluster() {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 64 * 1024).await;

    // Allocate guest cluster 0 (so the L2 table exists), and allocate and free a host cluster, so
    // we know where the next allocation will be
    image.write(&[0x11u8; 512][..], 0).await.unwrap();
    image.write(&[0x44u8; 512][..], 512).await.unwrap();
    let host = host_offset(&image, 512).await;
    image.discard_to_zero(512, 512).await.unwrap();

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // Write the first half of guest cluster 1, delaying the data write (but not the write that
    // fills the second half of the new cluster)
    *state.hold_range.lock() = Some(host..(host + 256));
    state.delay_writes.store(true, Ordering::Relaxed);
    let mut first = Box::pin(image.write(&[0x22u8; 256][..], 512));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*state.delayed_writes.lock(), [host]);
    state.delay_writes.store(false, Ordering::Relaxed);
    *state.hold_range.lock() = None;

    // Concurrently write the second half; this may or may not wait for the first write
    let mut second = Box::pin(image.write(&[0x33u8; 256][..], 512 + 256));
    let second_done = match second.as_mut().poll(&mut cx) {
        Poll::Ready(result) => {
            result.unwrap();
            true
        }
        Poll::Pending => false,
    };

    // Let the first write complete
    state.release_writes.store(true, Ordering::Relaxed);
    let Poll::Ready(result) = first.as_mut().poll(&mut cx) else {
        panic!("First write did not complete");
    };
    result.unwrap();
    if !second_done {
        second.await.unwrap();
    }

    let mut buf = [0u8; 512];
    image.read(&mut buf[..], 512).await.unwrap();
    assert!(
        buf[..256] == [0x22u8; 256] && buf[256..] == [0x33u8; 256],
        "Expected 0x22, then 0x33; read {:#04x}, then {:#04x}",
        buf[0],
        buf[256],
    );
}

/// A write with parallelization enabled that needs several separate allocations in the same L2
/// table must complete (and not wait for itself).
#[tokio::test]
async fn test_parallel_write_with_several_allocations() {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 64 * 1024).await;
    image.set_async_write_parallelization(4);

    // Allocate guest clusters 0 through 3, and free the host clusters of 1 and 3, so the next two
    // allocations are not adjacent
    image.write(&[0x11u8; 4 * 512][..], 0).await.unwrap();
    let first_free = host_offset(&image, 512).await;
    let second_free = host_offset(&image, 3 * 512).await;
    assert_ne!(second_free, first_free + 512);
    image.discard_to_zero(512, 512).await.unwrap();
    image.discard_to_zero(3 * 512, 512).await.unwrap();

    // Write guest clusters 4 and 5 in a single request
    let mut write = Box::pin(image.write(&[0x55u8; 2 * 512][..], 4 * 512));
    let mut result = None;
    for _ in 0..64 {
        if let Poll::Ready(r) = crate::test::mem_storage::poll_once(write.as_mut()) {
            result = Some(r);
            break;
        }
    }
    result.expect("Write did not complete").unwrap();
    drop(write);

    // This test is only meaningful if that needed two separate allocations
    assert_eq!(host_offset(&image, 4 * 512).await, first_free);
    assert_eq!(host_offset(&image, 5 * 512).await, second_free);

    let mut buf = [0u8; 2 * 512];
    image.read(&mut buf[..], 4 * 512).await.unwrap();
    assert!(buf == [0x55u8; 2 * 512], "Data not read back correctly");
}

#[tokio::test]
async fn enable_write_retries_cancelled_autoclear() -> io::Result<()> {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 32768).await;
    image.flush().await?;
    drop(image);
    state.data.lock()[88..96].copy_from_slice(&(1u64 << 63).to_be_bytes());
    let mut image =
        Qcow2::<MemStorage>::open_image(MemStorage::new(Arc::clone(&state), false), false).await?;
    *state.hold_range.lock() = Some(88..96);
    state.hold_writes.store(true, Ordering::Relaxed);
    let mut enable = Box::pin(image.enable_write());
    assert!(crate::test::mem_storage::poll_once(enable.as_mut()).is_pending());
    assert_eq!(state.held.lock().len(), 1);
    drop(enable);
    assert!(!image.writable());
    let unrelated_offset = 8 * 1024;
    let storage = MemStorage::new(Arc::clone(&state), false);
    *state.hold_range.lock() = Some(unrelated_offset..unrelated_offset + 8);
    let mut unrelated = Box::pin(storage.write(&[0xa5; 8][..], unrelated_offset));
    assert!(crate::test::mem_storage::poll_once(unrelated.as_mut()).is_pending());
    drop(unrelated);
    state.hold_writes.store(false, Ordering::Relaxed);
    image.enable_write().await?;
    assert!(image.writable());
    assert_eq!(*state.held.lock(), [(unrelated_offset, vec![0xa5; 8])]);
    assert_eq!(state.read_u64(88), 0);
    storage.settle_writes().await?;
    assert!(state.held.lock().is_empty());
    let image = FormatAccess::new(image);
    image.write(&[0x5a; 512][..], 0).await?;
    image.flush().await?;
    let mut data = [0; 512];
    image.read(&mut data[..], 0).await?;
    assert_eq!(data, [0x5a; 512]);
    Ok(())
}

#[tokio::test]
async fn interrupted_header_publication_can_be_retried() -> io::Result<()> {
    for cancelled in [false, true] {
        for grow_l1 in [false, true] {
            let state = Arc::new(MemStorageState::default());
            let qcow2 = crate::test::mem_storage::create_image(&state, 65536).await;
            let image = FormatAccess::new(qcow2);
            image.write(&[0x5a; 512][..], 0).await?;
            image.flush().await?;
            let new_size = if grow_l1 { 4 * 1024 * 1024 } else { 131072 };
            if cancelled {
                *state.hold_range.lock() = Some(0..512);
                state.hold_writes.store(true, Ordering::Relaxed);
                let mut resize = Box::pin(image.resize_grow(new_size, PreallocateMode::None));
                assert!(crate::test::mem_storage::poll_once(resize.as_mut()).is_pending());
                assert_eq!(state.held.lock().len(), 1);
                drop(resize);
                state.hold_writes.store(false, Ordering::Relaxed);
            } else {
                *state.fail_write_offset.lock() = Some(0);
                assert!(image
                    .resize_grow(new_size, PreallocateMode::None)
                    .await
                    .is_err());
            }
            // Repair the retained header before retrying growth, without reopening or poisoning.
            image.flush().await?;
            image.resize_grow(new_size, PreallocateMode::None).await?;
            image.write(&[0x6b; 512][..], new_size - 512).await?;
            image.flush().await?;
            image.sync().await?;
            assert!(state.held.lock().is_empty());
            let reopened = Qcow2::<MemStorage>::builder(MemStorage::new(Arc::clone(&state), false))
                .write(true)
                .open(DenyImplicitOpenGate::default())
                .await?;
            let reopened = FormatAccess::new(reopened);
            assert_eq!(reopened.size(), new_size);
            let mut data = [0; 512];
            reopened.read(&mut data[..], 0).await?;
            assert_eq!(data, [0x5a; 512]);
            reopened.read(&mut data[..], new_size - 512).await?;
            assert_eq!(data, [0x6b; 512]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_refblock_write_cannot_overwrite_retry() -> io::Result<()> {
    let state = Arc::new(MemStorageState::default());
    let image = create_image(&state, 32768).await;
    image.write(&[0x11; 512][..], 0).await?;
    image.flush().await?;
    image.sync().await?;
    let rb_offset = state.read_u64(state.read_u64(48));

    image.write(&[0x22; 512][..], 512).await?;
    *state.hold_range.lock() = Some(rb_offset..rb_offset + 512);
    state.hold_writes.store(true, Ordering::Relaxed);
    let mut flush = Box::pin(image.flush());
    assert!(crate::test::mem_storage::poll_once(flush.as_mut()).is_pending());
    assert_eq!(state.held.lock().len(), 1);
    drop(flush);
    state.hold_writes.store(false, Ordering::Relaxed);

    // The retry must settle the old refblock before publishing this new allocation.
    image.write(&[0x33; 512][..], 1024).await?;
    image.flush().await?;
    image.sync().await?;
    assert!(state.held.lock().is_empty());
    drop(image);

    let reopened =
        Qcow2::<MemStorage>::open_image(MemStorage::new(Arc::clone(&state), false), true).await?;
    let mut data = [0; 1536];
    FormatAccess::new(reopened).read(&mut data[..], 0).await?;
    assert_eq!(&data[..512], &[0x11; 512]);
    assert_eq!(&data[512..1024], &[0x22; 512]);
    assert_eq!(&data[1024..], &[0x33; 512]);
    Ok(())
}

#[tokio::test]
async fn test_cancelled_physical_discard_keeps_clusters_owned() -> io::Result<()> {
    let state = Arc::new(MemStorageState::default());
    let mut qcow2 = crate::test::mem_storage::create_image(&state, 64 * 1024).await;
    qcow2.set_discard_passthrough(true);
    let image = FormatAccess::new(qcow2);

    image.write(&[0x11u8; 1024][..], 0).await?;
    image.flush().await?;
    image.sync().await?;
    let old_offset = host_offset(&image, 0).await;
    assert_eq!(host_offset(&image, 512).await, old_offset + 512);
    let cluster = old_offset / 512;
    let reftable = read_u64(&state, 48);
    let refblock = read_u64(&state, reftable + (cluster / 256) * 8);
    let refcount_offset = (refblock + (cluster % 256) * 2) as usize;
    assert!(
        cluster % 256 < 255,
        "fixture must keep the run in one refblock"
    );

    state.hold_discards.store(true, Ordering::Relaxed);
    // Only metadata flushes run concurrently; no data access holds a discarded mapping.
    let mut discard = Box::pin(unsafe { image.discard_to_zero_unsafe(0, 1024) });
    assert!(crate::test::mem_storage::poll_once(discard.as_mut()).is_pending());
    assert_eq!(*state.held_discards.lock(), [(old_offset, 512)]);
    // A concurrent flush must observe both final references while discard is pending.
    image.flush().await?;
    assert_eq!(
        &state.data.lock()[refcount_offset..refcount_offset + 4],
        &[0, 1, 0, 1]
    );
    drop(discard);
    state.hold_discards.store(false, Ordering::Relaxed);

    let new_data = [0x33u8; 1024];
    image.write(&new_data[..], 1024).await?;
    for guest_offset in [1024, 1536] {
        let new_offset = host_offset(&image, guest_offset).await;
        assert!(new_offset < old_offset || new_offset >= old_offset + 1024);
    }
    image.flush().await?;
    image.sync().await?;
    MemStorage::new(Arc::clone(&state), false)
        .settle_writes()
        .await?;
    assert!(state.held_discards.lock().is_empty());
    assert_eq!(*state.discarded.lock(), [(old_offset, 512)]);
    image.sync().await?;
    drop(image);

    let reopened = open_image(&state).await;
    let mut actual = [0xa5u8; 2048];
    reopened.read(&mut actual[..], 0).await?;
    assert_eq!(&actual[..1024], &[0u8; 1024]);
    assert_eq!(&actual[1024..], &new_data);
    reopened.flush().await?;
    Ok(())
}
