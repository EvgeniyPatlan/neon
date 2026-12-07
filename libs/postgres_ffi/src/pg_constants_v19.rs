// Postgres 19 constants. Same item names as pg_constants_v18.rs.
//
// WAL and control file changes from REL_18_7 to REL_19_0 (the Neon fork
// REL_19_STABLE_neon cd85af729cb), read from the same headers as the list in
// pg_constants_v18.rs:
//
// - XLOG_PAGE_MAGIC (xlog_internal.h): 0xD118 -> 0xD122 (bindgen).
// - XLP_BKP_REMOVABLE (0x0004) is gone; XLP_FIRST_IS_OVERWRITE_CONTRECORD moved
//   from 0x0008 to 0x0004 and XLP_ALL_FLAGS is 0x0007. xlog_utils.rs makes
//   XLP_BKP_REMOVABLE 0 on 19, so generated page headers never set 0x0004.
// - PG_CONTROL_VERSION (pg_control.h): 1800 -> 1905.
// - CATALOG_VERSION_NO (catversion.h): 202506291 -> 202610061.
// - CheckPoint: new `bool logicalDecodingEnabled` after wal_level (bindgen).
// - ControlFileData: new `uint32 slru_pages_per_segment` and
//   `uint32 data_checksum_version_init` (before data_checksum_version)
//   (bindgen). See clear_data_checksum_version_init below.
// - New XLOG record kinds (pg_control.h): XLOG_ASSIGN_LSN (0xC0, a dummy int)
//   and XLOG_LOGICAL_DECODING_STATUS_CHANGE (0xF0, one bool).
// - XLOG_CHECKPOINT_REDO now carries xl_checkpoint_redo { int wal_level }
//   (walrecord::v19::XlCheckpointRedo).
// - MultiXactOffset (c.h) is 64 bits wide (bindgen): xl_multixact_create has
//   4 bytes of padding before moff, xl_multixact_truncate is
//   {oldestMultiDB, oldestMulti, oldestOffset} (walrecord::v19), and an
//   offsets page holds BLCKSZ / 8 offsets.
// - heapam_xlog.h: XLOG_HEAP2_VISIBLE (0x40) and xl_heap_visible are gone;
//   xl_heap_prune.flags is uint16 (the `reason` byte is gone) and may carry
//   XLHP_VM_ALL_VISIBLE / XLHP_VM_ALL_FROZEN with a VM block; new
//   XLH_DELETE_NO_LOGICAL. Decoding these is the storage task's.
// - RepOriginId (origin.h) was renamed ReplOriginId (build.rs allowlists both).
// - Unchanged: rmgr ids, XLogRecord and block headers (BKPBLOCK_*, BKPIMAGE_*),
//   xl_end_of_recovery, xl_parameter_change, the xl_heap_* structs decoded in
//   walrecord.rs, xl_xact_* (xl_xact_stats_item stays 16 bytes),
//   xl_smgr_*, xl_dbase_*, RelMapFile, the initdb subdirectory list, the
//   HEAP_*_BLKREF_* ids, and access/neon_xlog.h (byte-identical to 18's).
//
use crate::PgMajorVersion;

pub const MY_PGVERSION: PgMajorVersion = PgMajorVersion::PG19;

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

/// sizeof(xl_heap_prune) (heapam_xlog.h): `uint16 flags`; the conflict
/// horizon xid follows unaligned if XLHP_HAS_CONFLICT_HORIZON is set.
pub const SIZE_OF_HEAP_PRUNE: usize = 2;
/// xl_heap_prune.flags: the VM bits the record sets. With them the VM page is
/// registered as block 1 (log_heap_prune_and_freeze()).
pub const XLHP_VM_ALL_VISIBLE: u16 = 1 << 8;
pub const XLHP_VM_ALL_FROZEN: u16 = 1 << 9;
/// Block id of the VM page in a prune record that sets VM bits.
pub const HEAP_PRUNE_BLKREF_VM: u8 = 1;


pub const XLOG_OVERWRITE_CONTRECORD: u8 = 0xD0;
pub const XLOG_CHECKPOINT_REDO: u8 = 0xE0;


// Items 18 has too.

/// sizeof(xl_xact_stats_item) in xact.h, unchanged from 18.
pub const SIZEOF_XL_XACT_STATS_ITEM: usize = 16;

/// Block ids of upstream RM_HEAP / RM_HEAP2 records (heapam_xlog.h), unchanged from 18.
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

/// Zero the initdb-time data checksum state that 19 keeps beside the current one
/// (data_checksum_version). Neon does not maintain page checksums, so the pg_control
/// it generates must not claim them in either field.
pub fn clear_data_checksum_version_init(pg_control: &mut ControlFileData) {
    pg_control.data_checksum_version_init = 0;
}

/// 19 records SLRU_PAGES_PER_SEGMENT in pg_control (and refuses to start with another
/// value). The pageserver's SLRU keys, segment numbers and basebackup segment files assume
/// pg_constants::SLRU_PAGES_PER_SEGMENT (32), so a control file with another value is refused.
pub fn check_slru_pages_per_segment(pg_control: &ControlFileData) -> anyhow::Result<()> {
    anyhow::ensure!(
        pg_control.slru_pages_per_segment == crate::pg_constants::SLRU_PAGES_PER_SEGMENT,
        "pg_control has slru_pages_per_segment {}, but only {} (SLRU_PAGES_PER_SEGMENT) is \
         supported",
        pg_control.slru_pages_per_segment,
        crate::pg_constants::SLRU_PAGES_PER_SEGMENT
    );
    Ok(())
}
