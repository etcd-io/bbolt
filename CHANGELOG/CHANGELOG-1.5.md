
<hr>

## v1.5.2(TBD)

### BoltDB
- [Add option `NoMadviseRandom` to skip `madvise(MADV_RANDOM)` on the data mmap](https://github.com/etcd-io/bbolt/pull/1405)
- Fix [reject bucket names longer than `MaxKeySize`](https://github.com/etcd-io/bbolt/pull/1407)
- Fix [crash on 32-bit CPUs](https://github.com/etcd-io/bbolt/pull/1420)
- Fix [lock wait on AIX](https://github.com/etcd-io/bbolt/pull/1431)

<hr>

## v1.5.1(2026-12-07)

### BoltDB
- [Fix version string not updated for v1.5.0 release](https://github.com/etcd-io/bbolt/pull/1230)
- [Generate unified version output for both 'bbolt version' and 'bbolt -v'](https://github.com/etcd-io/bbolt/pull/1251)
- [Add support for `sparc64` arch](https://github.com/etcd-io/bbolt/pull/1299)
- Fix [Check overflow pages for reachable-freed corruption in `Tx.Check`](https://github.com/etcd-io/bbolt/pull/1377)
- Fix [persisting incorrect free page IDs when deleting a bucket with multiple nested buckets](https://github.com/etcd-io/bbolt/pull/1381)

### CMD
- [Reject compacting a database onto itself](https://github.com/etcd-io/bbolt/pull/1295)
- [Reject out of range item ids in page-item](https://github.com/etcd-io/bbolt/pull/1327)

<hr>

## v1.5.0(2026-06-21)
There isn't any production code change since v1.5.0-rc.0. Only golang patch version is bumped.

<hr>

## v1.5.0-rc.0(2026-05-27)

### BoltDB
- Add support for data file size limit, see [PR/929](https://github.com/etcd-io/bbolt/pull/929) and [PR/1210](https://github.com/etcd-io/bbolt/pull/1210)
- [Remove the unused txs list](https://github.com/etcd-io/bbolt/pull/973)
- [Add option `NoStatistics` to make the statistics optional](https://github.com/etcd-io/bbolt/pull/977)
- [Move panic handling from goroutine to the parent function](https://github.com/etcd-io/bbolt/pull/1153)
- [Recover from panics in tx.check](https://github.com/etcd-io/bbolt/pull/1164)
- [freelist/hashmap: batch contiguous IDs when merging free spans](https://github.com/etcd-io/bbolt/pull/1179)

<hr>
