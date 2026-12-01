//! Durability ordering of dependent metadata writes.

use super::*;
use crate::test::mem_storage::{create_image, MemStorageState, StorageEvent};

fn load_u64(data: &[u8], offset: usize) -> u64 {
    data.get(offset..offset + 8)
        .map(|bytes| u64::from_be_bytes(bytes.try_into().unwrap()))
        .unwrap_or(0)
}

fn assert_owned_clusters(data: &[u8], event_index: usize) {
    let cluster_size = 512;
    let l1 = load_u64(data, 40) as usize;
    let rt = load_u64(data, 48) as usize;
    let entries = u32::from_be_bytes(data[36..40].try_into().unwrap()) as usize;
    let owned = |offset: usize| {
        let cluster = offset / cluster_size;
        let rb = load_u64(data, rt + cluster / 256 * 8) as usize;
        let entry = rb + cluster % 256 * 2;
        let refcount = data
            .get(entry..entry + 2)
            .map(|bytes| u16::from_be_bytes(bytes.try_into().unwrap()))
            .unwrap_or(0);
        assert!(
            rb != 0 && refcount != 0,
            "unowned cluster at {offset:#x} after storage event {event_index}"
        );
    };
    let rt_clusters = u32::from_be_bytes(data[56..60].try_into().unwrap()) as usize;
    for (offset, length) in [
        (0, cluster_size),
        (rt, rt_clusters * cluster_size),
        (l1, entries * 8),
    ] {
        for cluster in (offset..offset + length).step_by(cluster_size) {
            owned(cluster);
        }
    }
    for index in 0..rt_clusters * cluster_size / 8 {
        let rb = load_u64(data, rt + index * 8) as usize;
        if rb != 0 {
            owned(rb);
        }
    }
    for index in 0..entries {
        let l2 = (load_u64(data, l1 + index * 8) & 0x00ff_ffff_ffff_fe00) as usize;
        if l2 == 0 {
            continue;
        }
        owned(l2);
        for index in 0..cluster_size / 8 {
            let entry = load_u64(data, l2 + index * 8);
            let offset = (entry & 0x00ff_ffff_ffff_fe00) as usize;
            if offset != 0 {
                owned(offset);
            }
        }
    }
}

fn apply_write(data: &mut Vec<u8>, offset: u64, payload: &[u8]) {
    let start = offset as usize;
    data.resize(data.len().max(start + payload.len()), 0);
    data[start..start + payload.len()].copy_from_slice(payload);
}

fn check_power_cuts(mut durable: Vec<u8>, events: Vec<StorageEvent>) {
    let mut pending = Vec::new();
    for (index, event) in events.into_iter().enumerate() {
        match event {
            StorageEvent::Write(offset, payload) => {
                let mut crash = durable.clone();
                apply_write(&mut crash, offset, &payload);
                assert_owned_clusters(&crash, index);
                pending.push((offset, payload));
            }
            StorageEvent::Sync => {
                for (offset, payload) in pending.drain(..) {
                    apply_write(&mut durable, offset, &payload);
                }
                assert_owned_clusters(&durable, index);
            }
        }
    }
}

#[maybe_async::test(feature = "sync", async(feature = "async", tokio::test))]
async fn metadata_dependencies_survive_reordered_host_writeback() -> io::Result<()> {
    let state = Arc::new(MemStorageState::default());
    let mut image = create_image(&state, 32768).await;
    image.flush().await?;
    image.sync().await?;
    // Force both caches to evict dirty tables during the large allocation below.
    image.caches = Arc::new(MetadataCaches::new(&image.metadata, &image.header, 2, 2));
    image.allocator = Some(Mutex::new(
        Allocator::new(
            Arc::clone(&image.metadata),
            Arc::clone(&image.header),
            Arc::clone(&image.caches),
            Arc::clone(&image.clusters_to_free),
            &image.l1_table,
        )
        .await?,
    ));
    let baseline = state.data.lock().clone();
    *state.events.lock() = Some(Vec::new());

    let mut access = FormatAccess::new(image);
    access.write(&[0x5a; 512][..], 0).await?;
    access.flush().await?;
    access.sync().await?;
    // Grow across L1 and refcount table boundaries, free clusters, and reuse them.
    let size = 9 * 1024 * 1024;
    access.resize_grow(size, PreallocateMode::None).await?;
    access
        .write(vec![0x6b; size as usize].as_slice(), 0)
        .await?;
    access.flush().await?;
    access.sync().await?;
    access.discard_to_zero(0, size).await?;
    access.resize_shrink(32768).await?;
    access.write(&[0x7c; 512][..], 0).await?;
    access.flush().await?;
    access.sync().await?;
    let events = state.events.lock().take().unwrap();
    check_power_cuts(baseline, events);
    Ok(())
}

/// A partial new-cluster write must persist the implicit zeroes it preserves.
#[maybe_async::test(feature = "sync", async(feature = "async", tokio::test))]
async fn internal_cow_persists_preserved_bytes_only() -> io::Result<()> {
    for partial in [false, true] {
        let state = Arc::new(MemStorageState::default());
        let image = FormatAccess::new(create_image(&state, 1024).await);
        image.write(&[0x11; 512][..], 0).await?;
        image.flush().await?;
        image.sync().await?;
        *state.events.lock() = Some(Vec::new());
        let bytes = vec![0x5a; if partial { 1 } else { 512 }];
        image
            .write(bytes.as_slice(), if partial { 544 } else { 512 })
            .await?;
        let syncs = state
            .events
            .lock()
            .as_ref()
            .unwrap()
            .iter()
            .filter(|event| matches!(event, StorageEvent::Sync))
            .count();
        assert_eq!(syncs, usize::from(partial));
        image.flush().await?;
        let mut actual = [0; 512];
        image.read(&mut actual[..], 512).await?;
        if partial {
            assert_eq!(actual[32], 0x5a);
            actual[32] = 0;
            assert_eq!(actual, [0; 512]);
        } else {
            assert_eq!(actual, [0x5a; 512]);
        }
    }
    Ok(())
}
