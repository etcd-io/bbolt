
<hr>

## v1.6.0(TBD)

### BoltDB
- [Add support for `sparc64` arch](https://github.com/etcd-io/bbolt/pull/1292)
- [Add protection into MoveBucket to prevent cyclic move](https://github.com/etcd-io/bbolt/pull/1283)
- [Prevent Bucket from being copied by value](https://github.com/etcd-io/bbolt/pull/1300)
- [Truncate a new db file if its initialization fails, so a later `Open` doesn't fail with `file size too small`](https://github.com/etcd-io/bbolt/pull/1369)
- [Disallow calling `Check` in a writable transaction](https://github.com/etcd-io/bbolt/pull/1362).
  **Behavior change:** `Tx.Check()` now returns `errors.ErrTxWritable` when called in a
  writable transaction (e.g. inside `db.Update`), because the result was unreliable:
  changes which haven't been committed yet aren't checked. Call it in a read-only
  transaction instead (e.g. `db.View`), and don't run writable transactions at the
  same time.
- [Refactor `Check` to ensure it traverses all pages in a single pass](https://github.com/etcd-io/bbolt/pull/1354)
- [Prefetch child pages when checking buckets, which speeds up the freelist reconstruction on open](https://github.com/etcd-io/bbolt/pull/1355), see also followup changes in [PR/1402](https://github.com/etcd-io/bbolt/pull/1402)
- [Add option `NoMadviseRandom` to skip `madvise(MADV_RANDOM)` on the data mmap](https://github.com/etcd-io/bbolt/pull/1356)

<hr>
