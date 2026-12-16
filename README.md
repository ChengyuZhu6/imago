# Imago

Provides access to VM image formats.

Documentation:
* Stable (released): [https://docs.rs/imago](https://docs.rs/imago/latest/imago)
* *main* branch: [https://hreitz.gitlab.io/imago](https://hreitz.gitlab.io/imago)
* `sync` feature: [https://hreitz.gitlab.io/imago/sync](https://hreitz.gitlab.io/imago/sync)

Simple example (requires the `sync` feature):
```rust
use imago::file::File;
use imago::qcow2::Qcow2;
use imago::{FormatAccess, FormatDriverBuilder, PermissiveImplicitOpenGate};

let qcow2 =
    Qcow2::<File>::builder_path("image.qcow2").open(PermissiveImplicitOpenGate::default())?;

let qcow2 = FormatAccess::new(qcow2);

let mut buf = vec![0u8; 512];
qcow2.read(&mut buf, 0)?;
```

Another example, using the native async interface instead of sync wrapper functions, explicitly
overriding the implicit references contained in qcow2 files, and showcasing using different
types of storage (specifically normal files and null storage):
```rust
use imago::file::File;
use imago::null::Null;
use imago::qcow2::Qcow2;
use imago::raw::Raw;
use imago::{
    DenyImplicitOpenGate, DynStorage, FormatAccess, FormatDriverBuilder,
    PermissiveImplicitOpenGate, Storage, StorageOpenOptions,
};
use std::sync::Arc;

// Produce qcow2 instance with arbitrary (and potentially mixed) storage instances
// (By using `Box<dyn DynStorage>` as the `Storage` type.)

let backing_storage: Box<dyn DynStorage> = Box::new(Null::new(0));
let backing = Raw::builder(backing_storage)
    .open(DenyImplicitOpenGate::default())
    .await?;
let backing = Arc::new(FormatAccess::new(backing));

// `Box<dyn DynStorage>::open()` defaults to using the `imago::file::File` driver, so we can
// use paths with `Box<dyn DynStorage>`, too.
// Despite explicitly setting a backing image, we still need `PermissiveImplicitOpenGate`
// instead of `DenyImplicitOpenGate`, because `builder_path()` will need to implicitly open
// that storage object.  Passing an explicitly opened storage object via `builder()` would
// remedy that.
let qcow2 = Qcow2::builder_path("image.qcow2")
    .storage_open_options(StorageOpenOptions::new().direct(true))
    .write(true)
    .backing(Some(Arc::clone(&backing)))
    .open(PermissiveImplicitOpenGate::default())
    .await?;

let qcow2 = FormatAccess::new(qcow2);

let mut buf = vec![0u8; 512];
qcow2.read(&mut buf, 0).await?;

qcow2.flush().await?;
```

# Flushing

In async mode, given that `AsyncDrop` is not stable yet (and probably will not be stable for a
long time), callers must ensure that images are properly flushed before dropping them, i.e.
call `.flush().await` on any image that is not read-only.

(The synchronous wrapper `SyncFormatAccess` does perform a synchronous flush in its `Drop`
implementation.)

In sync mode, `FormatAccess` implements `Drop` and flushes automatically.

# Features

- `async` *(default)*: Build with `async` support, which requires `tokio` (for async locking),
  `async-trait`, and `futures`.

- `sync`: Build as a fully synchronous library, with no `async`, no `tokio` dependency.  All
  I/O methods become plain `fn`.  Enable via
  `imago = { default-features = false, features = ["sync"] }`.
  Incompatible with `async` and `sync-wrappers`.

- `sync-wrappers`: Provide synchronous wrappers for the native `async` interface.  Note that
  these build a `tokio` runtime in which they run the `async` functions, so prefer using `sync`
  instead, which provides native synchronous methods without the `tokio` overhead.
  Incompatible with `sync`, and planned to be deprecated in the future.

- `vm-memory`: Provide conversion functions `IoVector::from_volatile_slice` and
  `IoVectorMut::from_volatile_slice` to convert the vm-memory crate’s `[VolatileSlice]` arrays into
  imago’s native I/O vectors.

# QCOW2 runtime overlap checks

Runtime checks protect the header, active L1 and L2 tables, refcount table and
refcount blocks from overlapping payload writes, physical discard and writes of
new L1/L2 tables. Use `Qcow2OpenBuilder::overlap_checks()` or
`Qcow2::set_overlap_checks()` to choose which structures to check. The selected
metadata structures are checked against live pointers. Writable-open ownership
validation is independent of these settings.

# Interrupted QCOW2 metadata writes

Dropped storage writes may still finish later. Metadata retries settle outstanding
writes before publishing a newer snapshot; storage backends must implement
`settle_writes()` when their cancelled I/O can complete asynchronously.
Backends that can track overlapping requests may implement
`settle_writes_in_range()` to avoid waiting for unrelated writes during metadata
retries. Reclamation uses the whole-storage wait.

An interrupted header update retains the new in-memory size or table and is retried
by `flush()`. The old table can leak rather than becoming reusable while it may
still be referenced on disk. An error from resize therefore does not imply that
the old size was restored. Finish outstanding I/O and flush before reopening the
image. No on-disk corruption flag or permanent in-memory failure state is added.

Physical discard of released QCOW2 data clusters is disabled by default. Enable
`Qcow2::set_discard_passthrough(true)` to reclaim host storage at the cost of
additional I/O. Completed discard errors are advisory and are not retried.
Cancelled discards can leak space because clusters stay owned while discarded
I/O may still complete. Shared clusters are never physically discarded. QCOW2
v2 zero-discard keeps its existing unsupported behavior.

Payload synchronization is limited to COW that preserves existing or implicit
cluster bytes before publishing a replacement mapping. Full-cluster overwrites
and writes to already allocated clusters do not add a payload barrier.
