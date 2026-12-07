//! Decoder tests on hand-built WAL records.
//!
//! Each record is assembled byte by byte the way XLogRecordAssemble() lays
//! it out: the 24-byte XLogRecord header, one XLogRecordBlockHeader per
//! registered block (no images), the short main data header, the block data
//! and then the main data. The record CRC is not checked by the decoder.

use bytes::{BufMut, Bytes, BytesMut};
use pageserver_api::shard::ShardIdentity;
use postgres_ffi::walrecord::XlXactParsedRecord;
use postgres_ffi::{PgMajorVersion, pg_constants};
use postgres_ffi_types::forknum::{MAIN_FORKNUM, VISIBILITYMAP_FORKNUM};
use utils::lsn::Lsn;

use crate::models::*;

const SPC: u32 = 1663;
const DB: u32 = 5;
const REL: u32 = 16384;

struct Blk {
    id: u8,
    forknum: u8,
    blkno: u32,
    /// relfilenode; tablespace and database are always SPC and DB.
    rel: u32,
    data: &'static [u8],
}

fn heap(id: u8, blkno: u32) -> Blk {
    Blk {
        id,
        forknum: MAIN_FORKNUM,
        blkno,
        rel: REL,
        data: &[],
    }
}

fn vm(id: u8, blkno: u32) -> Blk {
    Blk {
        id,
        forknum: VISIBILITYMAP_FORKNUM,
        blkno,
        rel: REL,
        data: &[],
    }
}

fn record(rmid: u8, info: u8, blocks: &[Blk], main: &[u8]) -> Bytes {
    assert!(main.len() < 256, "short main data header only");
    let mut body = BytesMut::new();
    let mut prev_rel: Option<u32> = None;
    for b in blocks {
        body.put_u8(b.id);
        let same_rel = prev_rel == Some(b.rel);
        let mut fork_flags = b.forknum;
        if !b.data.is_empty() {
            fork_flags |= pg_constants::BKPBLOCK_HAS_DATA;
        }
        if same_rel {
            fork_flags |= pg_constants::BKPBLOCK_SAME_REL;
        }
        body.put_u8(fork_flags);
        body.put_u16_le(b.data.len() as u16);
        if !same_rel {
            body.put_u32_le(SPC);
            body.put_u32_le(DB);
            body.put_u32_le(b.rel);
            prev_rel = Some(b.rel);
        }
        body.put_u32_le(b.blkno);
    }
    if !main.is_empty() {
        body.put_u8(pg_constants::XLR_BLOCK_ID_DATA_SHORT);
        body.put_u8(main.len() as u8);
    }
    for b in blocks {
        body.put_slice(b.data);
    }
    body.put_slice(main);

    let mut rec = BytesMut::new();
    rec.put_u32_le(24 + body.len() as u32); // xl_tot_len
    rec.put_u32_le(1000); // xl_xid
    rec.put_u64_le(0); // xl_prev
    rec.put_u8(info); // xl_info
    rec.put_u8(rmid); // xl_rmid
    rec.put_u16_le(0); // padding
    rec.put_u32_le(0); // xl_crc
    rec.put_slice(&body);
    rec.freeze()
}

fn decode(pg_version: PgMajorVersion, rec: Bytes) -> anyhow::Result<Option<MetadataRecord>> {
    let shard = ShardIdentity::unsharded();
    let mut recs =
        InterpretedWalRecord::from_bytes_filtered(rec, &[shard], Lsn(0x1000), pg_version)?;
    Ok(recs.remove(&shard).unwrap().metadata_record)
}

/// (new_heap_blkno, old_heap_blkno, flags) of a ClearVmBits record, checking
/// that it targets the VM fork of the record's relation.
fn vm_bits(md: Option<MetadataRecord>) -> (Option<u32>, Option<u32>, u8) {
    let c = match md {
        Some(MetadataRecord::Heapam(HeapamRecord::ClearVmBits(c)))
        | Some(MetadataRecord::Neonrmgr(NeonrmgrRecord::ClearVmBits(c))) => c,
        _ => panic!("expected a ClearVmBits record"),
    };
    assert_eq!(c.vm_rel.forknum, VISIBILITYMAP_FORKNUM);
    assert_eq!(
        (c.vm_rel.spcnode, c.vm_rel.dbnode, c.vm_rel.relnode),
        (SPC, DB, REL)
    );
    (c.new_heap_blkno, c.old_heap_blkno, c.flags)
}

/// xl_neon_heap_update: old_xmax, old_offnum, old_infobits_set, flags, t_cid,
/// new_xmax, new_offnum (neon_xlog.h, same in the v16, v17, v18 and v19 forks).
fn neon_update_main(flags: u8) -> Vec<u8> {
    let mut m = BytesMut::new();
    m.put_u32_le(1001);
    m.put_u16_le(3);
    m.put_u8(0);
    m.put_u8(flags);
    m.put_u32_le(0);
    m.put_u32_le(0);
    m.put_u16_le(4);
    m.to_vec()
}

/// xl_heap_update (heapam_xlog.h, 16 and later): old_xmax, old_offnum,
/// old_infobits_set, flags, new_xmax, new_offnum.
fn heap_update_main(flags: u8) -> Vec<u8> {
    let mut m = BytesMut::new();
    m.put_u32_le(1001);
    m.put_u16_le(3);
    m.put_u8(0);
    m.put_u8(flags);
    m.put_u32_le(0);
    m.put_u16_le(4);
    m.to_vec()
}

const BOTH_CLEARED: u8 = pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED
    | pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED;

const NEON_RMGR_VERSIONS: [PgMajorVersion; 4] = [
    PgMajorVersion::PG16,
    PgMajorVersion::PG17,
    PgMajorVersion::PG18,
    PgMajorVersion::PG19,
];

#[test]
fn neon_heap_update_clears_vm_bits_of_both_heap_blocks() {
    for pg in NEON_RMGR_VERSIONS {
        let rec = record(
            pg_constants::RM_NEON_ID,
            pg_constants::XLOG_NEON_HEAP_UPDATE,
            &[heap(0, 10), heap(1, 20)],
            &neon_update_main(BOTH_CLEARED),
        );
        assert_eq!(
            vm_bits(decode(pg, rec).unwrap()),
            (Some(10), Some(20), pg_constants::VISIBILITYMAP_VALID_BITS),
            "{pg}"
        );
    }
}

#[test]
fn neon_heap_insert_clears_vm_bits() {
    for pg in NEON_RMGR_VERSIONS {
        let rec = record(
            pg_constants::RM_NEON_ID,
            pg_constants::XLOG_NEON_HEAP_INSERT,
            &[heap(0, 7)],
            &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
        );
        assert_eq!(
            vm_bits(decode(pg, rec).unwrap()),
            (Some(7), None, pg_constants::VISIBILITYMAP_VALID_BITS),
            "{pg}"
        );
    }
}

/// The fork's RM_NEON heap records never register a VM block. If one does,
/// the record is not in the format we decode (the old heap block of an
/// update would be taken from the wrong block), so ingestion must fail.
#[test]
fn neon_heap_record_with_vm_block_is_rejected() {
    for pg in NEON_RMGR_VERSIONS {
        let update = record(
            pg_constants::RM_NEON_ID,
            pg_constants::XLOG_NEON_HEAP_UPDATE,
            &[heap(0, 10), heap(1, 20), vm(3, 0)],
            &neon_update_main(BOTH_CLEARED),
        );
        assert!(decode(pg, update).is_err(), "update {pg}");

        let insert = record(
            pg_constants::RM_NEON_ID,
            pg_constants::XLOG_NEON_HEAP_INSERT,
            &[heap(0, 7), vm(1, 0)],
            &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
        );
        assert!(decode(pg, insert).is_err(), "insert {pg}");
    }
}

#[test]
fn heap2_lock_updated_clears_all_frozen_of_block_0() {
    // xl_heap_lock_updated: xmax, offnum, infobits_set, flags
    let main = [
        0xe9,
        0x03,
        0,
        0,
        2,
        0,
        0,
        pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED,
    ];
    for pg in [
        PgMajorVersion::PG14,
        PgMajorVersion::PG15,
        PgMajorVersion::PG16,
        PgMajorVersion::PG17,
        PgMajorVersion::PG18,
        PgMajorVersion::PG19,
    ] {
        let rec = record(
            pg_constants::RM_HEAP2_ID,
            pg_constants::XLOG_HEAP2_LOCK_UPDATED,
            &[heap(0, 42)],
            &main,
        );
        assert_eq!(
            vm_bits(decode(pg, rec).unwrap()),
            (None, Some(42), pg_constants::VISIBILITYMAP_ALL_FROZEN),
            "{pg}"
        );
    }
}

#[test]
fn pg18_heap2_lock_updated_with_vm_block_is_rejected() {
    let main = [
        0xe9,
        0x03,
        0,
        0,
        2,
        0,
        0,
        pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED,
    ];
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        pg_constants::XLOG_HEAP2_LOCK_UPDATED,
        &[heap(0, 42), vm(1, 0)],
        &main,
    );
    assert!(decode(PgMajorVersion::PG18, rec).is_err());
}

/// Vanilla 18 RM_HEAP update: block ids 0 = new heap, 1 = old heap. Without
/// VM blocks the old heap block is block id 1, or block id 0 when the
/// update stays on one page.
#[test]
fn pg18_vanilla_heap_update_uses_18_block_ids() {
    let rec = record(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_UPDATE,
        &[heap(0, 10), heap(1, 20)],
        &heap_update_main(BOTH_CLEARED),
    );
    assert_eq!(
        vm_bits(decode(PgMajorVersion::PG18, rec).unwrap()),
        (Some(10), Some(20), pg_constants::VISIBILITYMAP_VALID_BITS)
    );

    let same_page = record(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_HOT_UPDATE,
        &[heap(0, 10)],
        &heap_update_main(pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED),
    );
    assert_eq!(
        vm_bits(decode(PgMajorVersion::PG18, same_page).unwrap()),
        (None, Some(10), pg_constants::VISIBILITYMAP_VALID_BITS)
    );
}

/// Vanilla 18 RM_HEAP records with a VM block (block ids 1, 2 or 3) would
/// have heap redo attached to a VM page. Neon computes never write them, so
/// ingestion fails instead.
#[test]
fn pg18_vanilla_heap_records_with_vm_block_are_rejected() {
    // update: new heap 0, VM of new heap 2 (old heap on the same page)
    let update = record(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_UPDATE,
        &[heap(0, 10), vm(2, 0)],
        &heap_update_main(BOTH_CLEARED),
    );
    assert!(decode(PgMajorVersion::PG18, update).is_err(), "update");

    // insert: heap 0, VM 1
    let insert = record(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_INSERT,
        &[heap(0, 7), vm(1, 0)],
        &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
    );
    assert!(decode(PgMajorVersion::PG18, insert).is_err(), "insert");
}

/// A COMMIT PREPARED with one dropped-stats item and a twophase xid after
/// it: the xid is only right if the stats item size matches the version
/// (12 bytes before 18, 16 bytes in 18).
#[test]
fn xact_commit_prepared_with_dropped_stats() {
    for (pg, item_size) in [
        (PgMajorVersion::PG15, 12),
        (PgMajorVersion::PG16, 12),
        (PgMajorVersion::PG17, 12),
        (PgMajorVersion::PG18, 16),
        (PgMajorVersion::PG19, 16),
    ] {
        let mut m = BytesMut::new();
        m.put_i64_le(123); // xact_time
        m.put_u32_le(
            postgres_ffi::v15::bindings::XACT_XINFO_HAS_DROPPED_STATS
                | pg_constants::XACT_XINFO_HAS_TWOPHASE,
        );
        m.put_i32_le(1); // nitems
        m.put_bytes(0xAB, item_size);
        m.put_u32_le(777); // twophase xid
        let rec = record(
            pg_constants::RM_XACT_ID,
            pg_constants::XLOG_XACT_COMMIT_PREPARED | pg_constants::XLOG_XACT_HAS_INFO,
            &[],
            &m,
        );
        let parsed: XlXactParsedRecord = match decode(pg, rec).unwrap() {
            Some(MetadataRecord::Xact(XactRecord::CommitPrepared(c))) => c.parsed,
            _ => panic!("expected CommitPrepared for {pg}"),
        };
        assert_eq!(parsed.xid, 777, "{pg}");
    }
}

#[test]
fn pg18_dbase_create_file_copy() {
    let mut m = BytesMut::new();
    for v in [16400u32, 1663, 1, 1663] {
        m.put_u32_le(v);
    }
    let rec = record(
        pg_constants::RM_DBASE_ID,
        postgres_ffi::v18::bindings::XLOG_DBASE_CREATE_FILE_COPY,
        &[],
        &m,
    );
    match decode(PgMajorVersion::PG18, rec).unwrap() {
        Some(MetadataRecord::Dbase(DbaseRecord::Create(c))) => {
            assert_eq!(
                (c.db_id, c.tablespace_id, c.src_db_id, c.src_tablespace_id),
                (16400, 1663, 1, 1663)
            );
        }
        _ => panic!("expected DbaseCreate"),
    }
}

// Postgres 19 (owner decision D1-A).
//
// 19 has no XLOG_HEAP2_VISIBLE. VM bits are set by the three
// XLOG_HEAP2_PRUNE_* records, which carry XLHP_VM_ALL_VISIBLE (and
// XLHP_VM_ALL_FROZEN) in xl_heap_prune.flags and register the VM page as
// block 1. The decoder keeps that VM block, so the record is stored in the VM
// page's history and walredo replays it. Every other VM block is refused.

const PG19: PgMajorVersion = PgMajorVersion::PG19;

/// xl_heap_prune.flags bits (heapam_xlog.h, 19).
const XLHP_VM_ALL_VISIBLE: u16 = 1 << 8;
const XLHP_VM_ALL_FROZEN: u16 = 1 << 9;
const XLHP_HAS_CONFLICT_HORIZON: u16 = 1 << 3;

/// Main data of a prune record: xl_heap_prune { uint16 flags } and, with
/// XLHP_HAS_CONFLICT_HORIZON, the unaligned conflict horizon xid.
fn prune_main(flags: u16) -> Vec<u8> {
    let mut m = BytesMut::new();
    m.put_u16_le(flags);
    if flags & XLHP_HAS_CONFLICT_HORIZON != 0 {
        m.put_u32_le(999);
    }
    m.to_vec()
}

fn vm_of_rel(id: u8, blkno: u32, rel: u32) -> Blk {
    Blk {
        rel,
        ..vm(id, blkno)
    }
}

/// Decodes a record for an unsharded tenant and returns the whole result.
fn decode_full(pg_version: PgMajorVersion, rec: Bytes) -> anyhow::Result<InterpretedWalRecord> {
    let shard = ShardIdentity::unsharded();
    let mut recs =
        InterpretedWalRecord::from_bytes_filtered(rec, &[shard], Lsn(0x1000), pg_version)?;
    Ok(recs.remove(&shard).unwrap())
}

/// The values the batch stores, by key.
fn batch_values(
    rec: &InterpretedWalRecord,
) -> Vec<(pageserver_api::key::CompactKey, crate::models::value::Value)> {
    use utils::bin_ser::BeSer;

    rec.batch
        .metadata
        .iter()
        .filter_map(|m| match m {
            crate::serialized_batch::ValueMeta::Serialized(s) => {
                let off = s.batch_offset as usize;
                let val =
                    crate::models::value::Value::des(&rec.batch.raw[off..off + s.len]).unwrap();
                Some((s.key, val))
            }
            crate::serialized_batch::ValueMeta::Observed(_) => None,
        })
        .collect()
}

fn key_of(forknum: u8, rel: u32, blkno: u32) -> pageserver_api::key::CompactKey {
    pageserver_api::key::rel_block_to_key(
        pageserver_api::reltag::RelTag {
            spcnode: SPC,
            dbnode: DB,
            relnode: rel,
            forknum,
        },
        blkno,
    )
    .to_compact()
}

fn err_of(pg_version: PgMajorVersion, rec: Bytes) -> String {
    match decode(pg_version, rec) {
        Ok(_) => panic!("expected the record to be refused"),
        Err(e) => format!("{e:#}"),
    }
}

/// Under D1-A the VM block of a prune record is stored like the heap block:
/// the whole record, as a Postgres record for walredo, keyed to
/// (VISIBILITYMAP_FORKNUM, vm blkno). No ClearVmBits is emitted.
fn assert_prune_stored_for_heap_and_vm(info: u8, flags: u16, heap_blkno: u32, vm_blkno: u32) {
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        info,
        &[heap(0, heap_blkno), vm(1, vm_blkno)],
        &prune_main(flags),
    );
    let interpreted = decode_full(PG19, rec.clone()).unwrap();
    assert!(
        interpreted.metadata_record.is_none(),
        "a prune record has no metadata record"
    );
    let values = batch_values(&interpreted);
    let expected =
        crate::models::value::Value::WalRecord(crate::models::record::NeonWalRecord::Postgres {
            will_init: false,
            rec,
        });
    assert_eq!(
        values,
        vec![
            (key_of(MAIN_FORKNUM, REL, heap_blkno), expected.clone()),
            (key_of(VISIBILITYMAP_FORKNUM, REL, vm_blkno), expected),
        ]
    );
}

#[test]
fn v19_prune_with_vm_block_accepted() {
    assert_prune_stored_for_heap_and_vm(
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_ON_ACCESS,
        XLHP_VM_ALL_VISIBLE | XLHP_HAS_CONFLICT_HORIZON,
        10,
        0,
    );
}

/// COPY FREEZE on our 19 fork (78ab02c79ef): heap_multi_insert() logs the VM
/// bits with log_heap_prune_and_freeze() as PRUNE_VACUUM_SCAN, with no items,
/// no conflict horizon, no cleanup lock, the VM page as block 1 and
/// ALL_VISIBLE | ALL_FROZEN.
#[test]
fn v19_prune_copy_freeze_shape_accepted() {
    assert_prune_stored_for_heap_and_vm(
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_VACUUM_SCAN,
        XLHP_VM_ALL_VISIBLE | XLHP_VM_ALL_FROZEN,
        32800,
        1,
    );
}

/// The second VACUUM pass (lazy_vacuum_heap_page) sets VM bits through a
/// PRUNE_VACUUM_CLEANUP record on 19.
#[test]
fn v19_prune_vacuum_cleanup_with_vm_block_accepted() {
    assert_prune_stored_for_heap_and_vm(
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_VACUUM_CLEANUP,
        XLHP_VM_ALL_VISIBLE | XLHP_VM_ALL_FROZEN | XLHP_HAS_CONFLICT_HORIZON,
        5,
        0,
    );
}

#[test]
fn v19_prune_without_vm_block_accepted() {
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_ON_ACCESS,
        &[heap(0, 10)],
        &prune_main(XLHP_HAS_CONFLICT_HORIZON),
    );
    let interpreted = decode_full(PG19, rec).unwrap();
    assert!(interpreted.metadata_record.is_none());
    assert_eq!(batch_values(&interpreted).len(), 1);
}

#[test]
fn v19_prune_vm_block_without_vm_flag_refused() {
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_ON_ACCESS,
        &[heap(0, 10), vm(1, 0)],
        &prune_main(XLHP_HAS_CONFLICT_HORIZON),
    );
    let err = err_of(PG19, rec);
    assert!(err.contains("XLOG_HEAP2_PRUNE"), "{err}");
    assert!(err.contains("XLHP_VM_ALL_VISIBLE"), "{err}");

    // ALL_FROZEN alone is not enough either.
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_VACUUM_SCAN,
        &[heap(0, 10), vm(1, 0)],
        &prune_main(XLHP_VM_ALL_FROZEN),
    );
    let err = err_of(PG19, rec);
    assert!(err.contains("XLOG_HEAP2_PRUNE"), "{err}");
}

#[test]
fn v19_prune_vm_block_other_relation_refused() {
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_ON_ACCESS,
        &[heap(0, 10), vm_of_rel(1, 0, REL + 1)],
        &prune_main(XLHP_VM_ALL_VISIBLE),
    );
    let err = err_of(PG19, rec);
    assert!(err.contains("XLOG_HEAP2_PRUNE"), "{err}");
    assert!(err.contains("relation"), "{err}");
}

#[test]
fn v19_prune_vm_block_other_block_id_refused() {
    for blocks in [
        // VM block as block 2
        vec![heap(0, 10), vm(2, 0)],
        // VM block as block 0, the heap block missing
        vec![vm(0, 0)],
        // a second VM block
        vec![heap(0, 10), vm(1, 0), vm(2, 1)],
    ] {
        let rec = record(
            pg_constants::RM_HEAP2_ID,
            postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_VACUUM_SCAN,
            &blocks,
            &prune_main(XLHP_VM_ALL_VISIBLE | XLHP_VM_ALL_FROZEN),
        );
        let err = err_of(PG19, rec);
        assert!(err.contains("XLOG_HEAP2_PRUNE"), "{err}");
    }
}

/// The flag without the block: upstream always registers the VM page with
/// the flag, so this is a format we don't know.
#[test]
fn v19_prune_vm_flag_without_vm_block_refused() {
    let rec = record(
        pg_constants::RM_HEAP2_ID,
        postgres_ffi::v19::bindings::XLOG_HEAP2_PRUNE_ON_ACCESS,
        &[heap(0, 10)],
        &prune_main(XLHP_VM_ALL_VISIBLE),
    );
    let err = err_of(PG19, rec);
    assert!(err.contains("XLOG_HEAP2_PRUNE"), "{err}");
}

/// xl_heap_delete / xl_heap_lock: xmax, offnum, infobits_set, flags.
fn xmax_offnum_infobits_flags(flags: u8) -> Vec<u8> {
    let mut m = BytesMut::new();
    m.put_u32_le(1001);
    m.put_u16_le(3);
    m.put_u8(0);
    m.put_u8(flags);
    m.to_vec()
}

fn assert_refused_naming(rmid: u8, info: u8, blocks: &[Blk], main: &[u8], name: &str) {
    let err = err_of(PG19, record(rmid, info, blocks, main));
    assert!(err.contains(name), "{name}: {err}");
}

#[test]
fn v19_heap_insert_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_INSERT,
        &[heap(0, 7), vm(1, 0)],
        &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
        "XLOG_HEAP_INSERT",
    );
}

#[test]
fn v19_heap_delete_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_DELETE,
        &[heap(0, 7), vm(1, 0)],
        &xmax_offnum_infobits_flags(pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED),
        "XLOG_HEAP_DELETE",
    );
}

#[test]
fn v19_heap_update_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_UPDATE,
        &[heap(0, 10), heap(1, 20), vm(2, 0), vm(3, 0)],
        &heap_update_main(BOTH_CLEARED),
        "XLOG_HEAP_UPDATE",
    );
}

#[test]
fn v19_heap_lock_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_LOCK,
        &[heap(0, 7), vm(1, 0)],
        &xmax_offnum_infobits_flags(pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED),
        "XLOG_HEAP_LOCK",
    );
}

#[test]
fn v19_heap_multi_insert_with_vm_block_refused() {
    // xl_heap_multi_insert: flags, padding, ntuples = 0
    assert_refused_naming(
        pg_constants::RM_HEAP2_ID,
        pg_constants::XLOG_HEAP2_MULTI_INSERT,
        &[heap(0, 7), vm(1, 0)],
        &[pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED, 0, 0, 0],
        "XLOG_HEAP2_MULTI_INSERT",
    );
}

#[test]
fn v19_heap_lock_updated_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_HEAP2_ID,
        pg_constants::XLOG_HEAP2_LOCK_UPDATED,
        &[heap(0, 42), vm(1, 0)],
        &xmax_offnum_infobits_flags(pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED),
        "XLOG_HEAP2_LOCK_UPDATED",
    );
}

/// Any other heap record with a VM block is refused too: on 19 only the
/// prune records may carry one.
#[test]
fn v19_other_heap2_record_with_vm_block_refused() {
    // XLOG_HEAP2_NEW_CID (0x70), no VM block expected.
    assert_refused_naming(
        pg_constants::RM_HEAP2_ID,
        0x70,
        &[heap(0, 7), vm(1, 0)],
        &[0; 8],
        "RM_HEAP2",
    );
}

#[test]
fn v19_rm_neon_with_vm_block_refused() {
    assert_refused_naming(
        pg_constants::RM_NEON_ID,
        pg_constants::XLOG_NEON_HEAP_INSERT,
        &[heap(0, 7), vm(1, 0)],
        &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
        "RM_NEON",
    );
}

#[test]
fn v19_rm_neon_insert_clears_vm_from_flags() {
    let rec = record(
        pg_constants::RM_NEON_ID,
        pg_constants::XLOG_NEON_HEAP_INSERT,
        &[heap(0, 7)],
        &[5, 0, pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED],
    );
    assert_eq!(
        vm_bits(decode(PG19, rec).unwrap()),
        (Some(7), None, pg_constants::VISIBILITYMAP_VALID_BITS)
    );
}

/// Vanilla 19 RM_HEAP records without VM blocks decode as on 18.
#[test]
fn v19_vanilla_heap_update_uses_block_ids() {
    let rec = record(
        pg_constants::RM_HEAP_ID,
        pg_constants::XLOG_HEAP_UPDATE,
        &[heap(0, 10), heap(1, 20)],
        &heap_update_main(BOTH_CLEARED),
    );
    assert_eq!(
        vm_bits(decode(PG19, rec).unwrap()),
        (Some(10), Some(20), pg_constants::VISIBILITYMAP_VALID_BITS)
    );
}

fn raw_xlog(md: Option<MetadataRecord>) -> RawXlogRecord {
    match md {
        Some(MetadataRecord::Xlog(XlogRecord::Raw(raw))) => raw,
        _ => panic!("expected a raw xlog record"),
    }
}

/// XLOG_LOGICAL_DECODING_STATUS_CHANGE (one bool) goes to the pageserver,
/// which keeps CheckPoint.logicalDecodingEnabled up to date with it.
#[test]
fn v19_logical_decoding_status_change_is_passed_on() {
    let rec = record(
        pg_constants::RM_XLOG_ID,
        pg_constants::XLOG_LOGICAL_DECODING_STATUS_CHANGE,
        &[],
        &[1],
    );
    let raw = raw_xlog(decode(PG19, rec).unwrap());
    assert_eq!(raw.info, pg_constants::XLOG_LOGICAL_DECODING_STATUS_CHANGE);
    assert_eq!(&raw.buf[..], &[1]);

    let bad = record(
        pg_constants::RM_XLOG_ID,
        pg_constants::XLOG_LOGICAL_DECODING_STATUS_CHANGE,
        &[],
        &[1, 0],
    );
    let err = err_of(PG19, bad);
    assert!(err.contains("XLOG_LOGICAL_DECODING_STATUS_CHANGE"), "{err}");
}

/// XLOG_CHECKPOINT_REDO carries xl_checkpoint_redo { int wal_level } since
/// 19. Postgres redo does nothing with it; the decoder checks its size.
#[test]
fn v19_checkpoint_redo_carries_wal_level() {
    let rec = record(
        pg_constants::RM_XLOG_ID,
        postgres_ffi::v19::bindings::XLOG_CHECKPOINT_REDO,
        &[],
        &3i32.to_le_bytes(),
    );
    let raw = raw_xlog(decode(PG19, rec).unwrap());
    assert_eq!(raw.info, postgres_ffi::v19::bindings::XLOG_CHECKPOINT_REDO);
    let mut buf = raw.buf.clone();
    assert_eq!(
        postgres_ffi::walrecord::v19::XlCheckpointRedo::decode(&mut buf).wal_level,
        3
    );

    let bad = record(
        pg_constants::RM_XLOG_ID,
        postgres_ffi::v19::bindings::XLOG_CHECKPOINT_REDO,
        &[],
        &[],
    );
    let err = err_of(PG19, bad);
    assert!(err.contains("XLOG_CHECKPOINT_REDO"), "{err}");
}

/// XLOG_ASSIGN_LSN carries a dummy int, as XLogAssignLSN() writes it, and
/// changes nothing (xlog_redo()); the decoder does not pass it on.
#[test]
fn v19_assign_lsn_is_dropped() {
    // XLogAssignLSN(): int dummy = 0; XLogRegisterData(&dummy, sizeof(dummy))
    let rec = record(
        pg_constants::RM_XLOG_ID,
        pg_constants::XLOG_ASSIGN_LSN,
        &[],
        &0i32.to_le_bytes(),
    );
    let interpreted = decode_full(PG19, rec).unwrap();
    assert!(interpreted.metadata_record.is_none());
    assert!(batch_values(&interpreted).is_empty());

    // Any other size is a format we don't know. (A record cannot be empty:
    // only XLOG_SWITCH may have no content.)
    let bad = record(
        pg_constants::RM_XLOG_ID,
        pg_constants::XLOG_ASSIGN_LSN,
        &[],
        &[0; 8],
    );
    let err = err_of(PG19, bad);
    assert!(err.contains("XLOG_ASSIGN_LSN"), "{err}");
}

/// xl_multixact_create of 19 (64-bit MultiXactOffset): mid, 4 bytes of
/// padding, moff, nmembers, then the members (xid, status).
fn v19_multixact_create_main() -> Vec<u8> {
    let mut m = BytesMut::new();
    m.put_u32_le(5); // mid
    m.put_u32_le(0); // padding
    m.put_u64_le(0x1_0000_0010); // moff, above u32::MAX
    m.put_i32_le(2); // nmembers
    for xid in [1000u32, 1001] {
        m.put_u32_le(xid);
        m.put_u32_le(1); // MultiXactStatusForShare
    }
    m.to_vec()
}

/// 19's CREATE_ID decodes with its 64-bit layout, offset above u32::MAX included.
#[test]
fn v19_multixact_create_decodes_64bit_offset() {
    let rec = record(
        pg_constants::RM_MULTIXACT_ID,
        pg_constants::XLOG_MULTIXACT_CREATE_ID,
        &[],
        &v19_multixact_create_main(),
    );
    match decode(PG19, rec).unwrap() {
        Some(MetadataRecord::MultiXact(MultiXactRecord::Create64(c))) => {
            assert_eq!((c.mid, c.moff, c.nmembers), (5, 0x1_0000_0010, 2));
            let members: Vec<(u32, u32)> = c.members.iter().map(|m| (m.xid, m.status)).collect();
            assert_eq!(members, vec![(1000, 1), (1001, 1)]);
        }
        _ => panic!("expected MultiXact Create64"),
    }
}

/// 19's TRUNCATE_ID names the oldest multixact and members offset that are kept.
#[test]
fn v19_multixact_truncate_decodes_64bit_offset() {
    // xl_multixact_truncate of 19: oldestMultiDB, oldestMulti, oldestOffset (u64)
    let mut m = BytesMut::new();
    m.put_u32_le(5);
    m.put_u32_le(100);
    m.put_u64_le(0x1_0000_0000);
    let rec = record(
        pg_constants::RM_MULTIXACT_ID,
        pg_constants::XLOG_MULTIXACT_TRUNCATE_ID,
        &[],
        &m,
    );
    match decode(PG19, rec).unwrap() {
        Some(MetadataRecord::MultiXact(MultiXactRecord::Truncate64(t))) => {
            assert_eq!(
                (t.oldest_multi_db, t.oldest_multi, t.oldest_offset),
                (5, 100, 0x1_0000_0000)
            );
        }
        _ => panic!("expected MultiXact Truncate64"),
    }
}

/// The 14-18 multixact records still decode with their 32-bit layout.
#[test]
fn pg18_multixact_create_still_decodes() {
    let mut m = BytesMut::new();
    m.put_u32_le(5); // mid
    m.put_u32_le(16); // moff
    m.put_i32_le(1); // nmembers
    m.put_u32_le(1000);
    m.put_u32_le(1);
    let rec = record(
        pg_constants::RM_MULTIXACT_ID,
        pg_constants::XLOG_MULTIXACT_CREATE_ID,
        &[],
        &m,
    );
    match decode(PgMajorVersion::PG18, rec).unwrap() {
        Some(MetadataRecord::MultiXact(MultiXactRecord::Create(c))) => {
            assert_eq!((c.mid, c.moff, c.nmembers), (5, 16, 1));
        }
        _ => panic!("expected MultiXact Create"),
    }
}

#[test]
fn v19_dbase_create_file_copy() {
    let mut m = BytesMut::new();
    for v in [16400u32, 1663, 1, 1663] {
        m.put_u32_le(v);
    }
    let rec = record(
        pg_constants::RM_DBASE_ID,
        postgres_ffi::v19::bindings::XLOG_DBASE_CREATE_FILE_COPY,
        &[],
        &m,
    );
    match decode(PG19, rec).unwrap() {
        Some(MetadataRecord::Dbase(DbaseRecord::Create(c))) => {
            assert_eq!(
                (c.db_id, c.tablespace_id, c.src_db_id, c.src_tablespace_id),
                (16400, 1663, 1, 1663)
            );
        }
        _ => panic!("expected DbaseCreate"),
    }
}

/// Since 19 a members page follows a 64-bit offset. The pageserver numbers SLRU pages
/// with 32 bits, so a ZERO_PAGE record past that is refused, naming the record, rather
/// than wrapped onto an old, possibly live, page.
#[test]
fn v19_multixact_zero_page_above_u32_refused() {
    let zero_page = |info: u8, pageno: u64| {
        record(
            pg_constants::RM_MULTIXACT_ID,
            info,
            &[],
            &pageno.to_le_bytes(),
        )
    };
    let err = err_of(
        PG19,
        zero_page(pg_constants::XLOG_MULTIXACT_ZERO_MEM_PAGE, 1 << 32),
    );
    assert!(err.contains("XLOG_MULTIXACT_ZERO_MEM_PAGE"), "{err}");
    assert!(err.contains("4294967296"), "{err}");
    let err = err_of(
        PG19,
        zero_page(pg_constants::XLOG_MULTIXACT_ZERO_OFF_PAGE, 1 << 32),
    );
    assert!(err.contains("XLOG_MULTIXACT_ZERO_OFF_PAGE"), "{err}");

    let last = u32::MAX as u64;
    match decode(
        PG19,
        zero_page(pg_constants::XLOG_MULTIXACT_ZERO_MEM_PAGE, last),
    )
    .unwrap()
    {
        Some(MetadataRecord::MultiXact(MultiXactRecord::ZeroPage(z))) => {
            assert_eq!(
                z.slru_kind,
                pageserver_api::reltag::SlruKind::MultiXactMembers
            );
            assert_eq!((z.segno, z.rpageno), (u32::MAX / 32, 31));
        }
        _ => panic!("expected MultiXact ZeroPage"),
    }
}
