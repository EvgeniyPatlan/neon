// Postgres 18 constants. Same item names as pg_constants_v17.rs, plus the
// PG18-only items at the end.
//
// WAL format changes from REL_17_5 to REL_18_7, from
//   git diff REL_17_5 REL_18_7 -- src/include/access/*xlog*.h \
//     src/include/access/*_xlog.h src/include/catalog/pg_control.h \
//     src/include/storage/*.h src/include/access/xlogrecord.h \
//     src/include/catalog/catversion.h
// plus access/xact.h, access/rmgrlist.h, access/htup_details.h,
// catalog/storage_xlog.h, commands/dbcommands_xlog.h, utils/relmapper.h,
// replication/message.h, replication/origin.h and storage/standbydefs.h,
// and every `#define` that pg_constants.rs mirrors:
//
// - XLOG_PAGE_MAGIC (xlog_internal.h): 0xD116 -> 0xD118 (bindgen).
// - PG_CONTROL_VERSION (pg_control.h): 1700 -> 1800 (bindgen-visible via
//   ControlFileData.pg_control_version).
// - CATALOG_VERSION_NO (catversion.h): 202406281 -> 202506291.
// - ControlFileData (pg_control.h): new `bool default_char_signedness` after
//   data_checksum_version (bindgen; changes the struct layout). CheckPoint is
//   unchanged.
// - xl_xact_stats_item (xact.h, the XACT_XINFO_HAS_DROPPED_STATS items of
//   commit/abort records): `Oid objoid` became `uint32 objid_lo, objid_hi`,
//   so an item grows from 12 to 16 bytes (SIZEOF_XL_XACT_STATS_ITEM below).
// - xl_heap_inplace (heapam_xlog.h): offnum is now followed by dbId, tsId,
//   relcacheInitFileInval, nmsgs and the invalidation messages;
//   SizeOfHeapInplace became MinSizeOfHeapInplace (20: offnum@0, dbId@4,
//   tsId@8, relcacheInitFileInval@12, nmsgs@16), followed by nmsgs * 16
//   bytes of invalidation messages. Not decoded here.
// - Vanilla REL_18_7 (upstream f581fa729d8) registers visibility map blocks
//   in its RM_HEAP records (heapam_xlog.h, the HEAP_*_BLKREF_* block ids
//   below): INSERT, DELETE, LOCK and HEAP2_MULTI_INSERT use block 0 = heap
//   and block 1 = VM; UPDATE and HOT_UPDATE use 0 = new heap, 1 = old heap,
//   2 = VM of the new heap page, 3 = VM of the old heap page. The record
//   structs are unchanged.
//   The Neon fork does NOT do this: it emits insert, multi_insert, delete,
//   lock, update and hot_update as RM_NEON records (neon_xlog.h, same
//   format as v17) with no VM block reference, and XLOG_HEAP2_LOCK_UPDATED
//   registers only block 0 (heap). VM bits are cleared from the
//   XLH_*_CLEARED flags, as in v17. The HEAP_*_BLKREF_* ids only describe
//   vanilla WAL, which a Neon compute never produces.
// - XLOG_HASH_SQUEEZE_PAGE, MOVE_PAGE_CONTENTS, VACUUM_ONE_PAGE
//   (hash_xlog.h): comment fix only (a4e87604bcd); hashovfl.c registers the
//   same block ids as in 17. No struct change.
// - Unchanged: rmgr ids (rmgrlist.h), XLogRecord and the block headers
//   (xlogrecord.h: BKPBLOCK_*, BKPIMAGE_*), XLOG_* info codes in
//   pg_control.h, CheckPoint, xl_end_of_recovery, xl_parameter_change,
//   all xl_heap_* structs except xl_heap_inplace, xl_smgr_*, xl_dbase_*,
//   xl_relmap_update and RelMapFile, xl_logical_message, xl_running_xacts,
//   clog/multixact records, SharedInvalidationMessage (still 16 bytes), the
//   initdb subdirectory list, and every #define value mirrored in
//   pg_constants.rs.
//
// The Neon fork (REL_18_STABLE_neon 9d5f0c03a2c) differs from REL_18_7 in
// these WAL headers only by Neon's own additions: access/neon_xlog.h (RM_NEON
// records, byte-identical to the v17 fork's), XLHL_COMBOCID in heapam_xlog.h
// (also in the v17 fork), and hooks/prototypes in xlog.h, xloginsert.h,
// xlogreader.h, xlogrecovery.h and xlogutils.h that change no WAL format.

use crate::PgMajorVersion;

pub const MY_PGVERSION: PgMajorVersion = PgMajorVersion::PG18;

pub const XACT_XINFO_HAS_DROPPED_STATS: u32 = 1u32 << 8;

pub const XLOG_DBASE_CREATE_FILE_COPY: u8 = 0x00;
pub const XLOG_DBASE_CREATE_WAL_LOG: u8 = 0x10;
pub const XLOG_DBASE_DROP: u8 = 0x20;

pub const BKPIMAGE_APPLY: u8 = 0x02; /* page image should be restored during replay */
pub const BKPIMAGE_COMPRESS_PGLZ: u8 = 0x04; /* page image is compressed */
pub const BKPIMAGE_COMPRESS_LZ4: u8 = 0x08; /* page image is compressed */
pub const BKPIMAGE_COMPRESS_ZSTD: u8 = 0x10; /* page image is compressed */

pub const SIZEOF_RELMAPFILE: usize = 524; /* sizeof(RelMapFile) in relmapper.c */

// List of subdirectories inside pgdata.
// Copied from src/bin/initdb/initdb.c
pub const PGDATA_SUBDIRS: [&str; 23] = [
    "global",
    "pg_wal/archive_status",
    "pg_wal/summaries",
    "pg_commit_ts",
    "pg_dynshmem",
    "pg_notify",
    "pg_serial",
    "pg_snapshots",
    "pg_subtrans",
    "pg_twophase",
    "pg_multixact",
    "pg_multixact/members",
    "pg_multixact/offsets",
    "base",
    "base/1",
    "pg_replslot",
    "pg_tblspc",
    "pg_stat",
    "pg_stat_tmp",
    "pg_xact",
    "pg_logical",
    "pg_logical/snapshots",
    "pg_logical/mappings",
];

pub fn bkpimg_is_compressed(bimg_info: u8) -> bool {
    const ANY_COMPRESS_FLAG: u8 = BKPIMAGE_COMPRESS_PGLZ | BKPIMAGE_COMPRESS_LZ4 | BKPIMAGE_COMPRESS_ZSTD;

    (bimg_info & ANY_COMPRESS_FLAG) != 0
}


pub const XLOG_HEAP2_PRUNE_ON_ACCESS: u8 = 0x10;
pub const XLOG_HEAP2_PRUNE_VACUUM_SCAN: u8 = 0x20;
pub const XLOG_HEAP2_PRUNE_VACUUM_CLEANUP: u8 = 0x30;


pub const XLOG_OVERWRITE_CONTRECORD: u8 = 0xD0;
pub const XLOG_CHECKPOINT_REDO: u8 = 0xE0;


// PG18-only items.

/// sizeof(xl_xact_stats_item) in xact.h: int kind, Oid dboid, uint32 objid_lo,
/// uint32 objid_hi. It was 12 bytes (int kind, Oid dboid, Oid objoid) before 18.
pub const SIZEOF_XL_XACT_STATS_ITEM: usize = 16;

/// Block ids of upstream RM_HEAP / RM_HEAP2 records (heapam_xlog.h).
pub const HEAP_INSERT_BLKREF_HEAP: u8 = 0;
pub const HEAP_INSERT_BLKREF_VM: u8 = 1;
pub const HEAP_MULTI_INSERT_BLKREF_HEAP: u8 = 0;
pub const HEAP_MULTI_INSERT_BLKREF_VM: u8 = 1;
pub const HEAP_DELETE_BLKREF_HEAP: u8 = 0;
pub const HEAP_DELETE_BLKREF_VM: u8 = 1;
pub const HEAP_UPDATE_BLKREF_HEAP_NEW: u8 = 0;
pub const HEAP_UPDATE_BLKREF_HEAP_OLD: u8 = 1;
pub const HEAP_UPDATE_BLKREF_VM_NEW: u8 = 2;
pub const HEAP_UPDATE_BLKREF_VM_OLD: u8 = 3;
pub const HEAP_LOCK_BLKREF_HEAP: u8 = 0;
pub const HEAP_LOCK_BLKREF_VM: u8 = 1;

/// pg_control has no data_checksum_version_init before 19: nothing to clear.
pub fn clear_data_checksum_version_init(_pg_control: &mut ControlFileData) {}

/// pg_control has no slru_pages_per_segment before 19: SLRU_PAGES_PER_SEGMENT is 32.
pub fn check_slru_pages_per_segment(_pg_control: &ControlFileData) -> anyhow::Result<()> {
    Ok(())
}
