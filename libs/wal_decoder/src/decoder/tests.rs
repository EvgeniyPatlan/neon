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
    data: &'static [u8],
}

fn heap(id: u8, blkno: u32) -> Blk {
    Blk {
        id,
        forknum: MAIN_FORKNUM,
        blkno,
        data: &[],
    }
}

fn vm(id: u8, blkno: u32) -> Blk {
    Blk {
        id,
        forknum: VISIBILITYMAP_FORKNUM,
        blkno,
        data: &[],
    }
}

fn record(rmid: u8, info: u8, blocks: &[Blk], main: &[u8]) -> Bytes {
    assert!(main.len() < 256, "short main data header only");
    let mut body = BytesMut::new();
    let mut prev_rel = false;
    for b in blocks {
        body.put_u8(b.id);
        let mut fork_flags = b.forknum;
        if !b.data.is_empty() {
            fork_flags |= pg_constants::BKPBLOCK_HAS_DATA;
        }
        if prev_rel {
            fork_flags |= pg_constants::BKPBLOCK_SAME_REL;
        }
        body.put_u8(fork_flags);
        body.put_u16_le(b.data.len() as u16);
        if !prev_rel {
            body.put_u32_le(SPC);
            body.put_u32_le(DB);
            body.put_u32_le(REL);
            prev_rel = true;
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
/// new_xmax, new_offnum (neon_xlog.h, same in the v16, v17 and v18 forks).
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

const NEON_RMGR_VERSIONS: [PgMajorVersion; 3] = [
    PgMajorVersion::PG16,
    PgMajorVersion::PG17,
    PgMajorVersion::PG18,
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
