use anyhow::Context;
use byteorder::{ByteOrder, LittleEndian};
use bytes::BytesMut;
use pageserver_api::key::Key;
use pageserver_api::reltag::SlruKind;
use postgres_ffi::multixact::{mx_offset_entry_size, mx_offset_to_entry, mx_offset_to_page};
use postgres_ffi::v14::nonrelfile_utils::{
    mx_offset_to_flags_bitshift, mx_offset_to_flags_offset, mx_offset_to_member_offset,
    transaction_id_set_status,
};
use postgres_ffi::v19::nonrelfile_utils::{
    mx_offset_to_flags_bitshift as v19_mx_offset_to_flags_bitshift,
    mx_offset_to_flags_offset as v19_mx_offset_to_flags_offset,
    mx_offset_to_member_offset as v19_mx_offset_to_member_offset,
};
use postgres_ffi::{BLCKSZ, PgMajorVersion, pg_constants};
use postgres_ffi_types::forknum::VISIBILITYMAP_FORKNUM;
use tracing::*;
use utils::lsn::Lsn;
use wal_decoder::models::record::NeonWalRecord;

/// Can this request be served by neon redo functions
/// or we need to pass it to wal-redo postgres process?
pub(crate) fn can_apply_in_neon(rec: &NeonWalRecord) -> bool {
    // Currently, we don't have bespoken Rust code to replay any
    // Postgres WAL records. But everything else is handled in neon.
    #[allow(clippy::match_like_matches_macro)]
    match rec {
        NeonWalRecord::Postgres {
            will_init: _,
            rec: _,
        } => false,
        _ => true,
    }
}

pub(crate) fn apply_in_neon(
    record: &NeonWalRecord,
    lsn: Lsn,
    key: Key,
    page: &mut BytesMut,
) -> Result<(), anyhow::Error> {
    match record {
        NeonWalRecord::Postgres {
            will_init: _,
            rec: _,
        } => {
            anyhow::bail!("tried to pass postgres wal record to neon WAL redo");
        }
        //
        // Code copied from PostgreSQL `visibilitymap_prepare_truncate` function in `visibilitymap.c`
        //
        NeonWalRecord::TruncateVisibilityMap {
            trunc_byte,
            trunc_offs,
        } => {
            // sanity check that this is modifying the correct relation
            let (rel, _) = key.to_rel_block().context("invalid record")?;
            assert!(
                rel.forknum == VISIBILITYMAP_FORKNUM,
                "TruncateVisibilityMap record on unexpected rel {rel}"
            );
            let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];
            map[*trunc_byte + 1..].fill(0u8);
            /*----
             * Mask out the unwanted bits of the last remaining byte.
             *
             * ((1 << 0) - 1) = 00000000
             * ((1 << 1) - 1) = 00000001
             * ...
             * ((1 << 6) - 1) = 00111111
             * ((1 << 7) - 1) = 01111111
             *----
             */
            map[*trunc_byte] &= (1 << *trunc_offs) - 1;
        }
        NeonWalRecord::ClearVisibilityMapFlags {
            new_heap_blkno,
            old_heap_blkno,
            flags,
        } => {
            // sanity check that this is modifying the correct relation
            let (rel, blknum) = key.to_rel_block().context("invalid record")?;
            assert!(
                rel.forknum == VISIBILITYMAP_FORKNUM,
                "ClearVisibilityMapFlags record on unexpected rel {rel}"
            );
            if let Some(heap_blkno) = *new_heap_blkno {
                // Calculate the VM block and offset that corresponds to the heap block.
                let map_block = pg_constants::HEAPBLK_TO_MAPBLOCK(heap_blkno);
                let map_byte = pg_constants::HEAPBLK_TO_MAPBYTE(heap_blkno);
                let map_offset = pg_constants::HEAPBLK_TO_OFFSET(heap_blkno);

                // Check that we're modifying the correct VM block.
                assert!(map_block == blknum);

                // equivalent to PageGetContents(page)
                let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];

                map[map_byte as usize] &= !(flags << map_offset);
                // The page should never be empty, but we're checking it anyway as a precaution, so that if it is empty for some reason anyway, we don't make matters worse by setting the LSN on it.
                if !postgres_ffi::page_is_new(page) {
                    postgres_ffi::page_set_lsn(page, lsn);
                }
            }

            // Repeat for 'old_heap_blkno', if any
            if let Some(heap_blkno) = *old_heap_blkno {
                let map_block = pg_constants::HEAPBLK_TO_MAPBLOCK(heap_blkno);
                let map_byte = pg_constants::HEAPBLK_TO_MAPBYTE(heap_blkno);
                let map_offset = pg_constants::HEAPBLK_TO_OFFSET(heap_blkno);

                assert!(map_block == blknum);

                let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];

                map[map_byte as usize] &= !(flags << map_offset);
                // The page should never be empty, but we're checking it anyway as a precaution, so that if it is empty for some reason anyway, we don't make matters worse by setting the LSN on it.
                if !postgres_ffi::page_is_new(page) {
                    postgres_ffi::page_set_lsn(page, lsn);
                }
            }
        }
        // Non-relational WAL records are handled here, with custom code that has the
        // same effects as the corresponding Postgres WAL redo function.
        NeonWalRecord::ClogSetCommitted { xids, timestamp } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::Clog,
                "ClogSetCommitted record with unexpected key {key}"
            );
            for &xid in xids {
                let pageno = xid / pg_constants::CLOG_XACTS_PER_PAGE;
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

                // Check that we're modifying the correct CLOG block.
                assert!(
                    segno == expected_segno,
                    "ClogSetCommitted record for XID {xid} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "ClogSetCommitted record for XID {xid} with unexpected key {key}"
                );

                transaction_id_set_status(xid, pg_constants::TRANSACTION_STATUS_COMMITTED, page);
            }

            // Append the timestamp
            if page.len() == BLCKSZ as usize + 8 {
                page.truncate(BLCKSZ as usize);
            }
            if page.len() == BLCKSZ as usize {
                page.extend_from_slice(&timestamp.to_be_bytes());
            } else {
                warn!(
                    "CLOG blk {} in seg {} has invalid size {}",
                    blknum,
                    segno,
                    page.len()
                );
            }
        }
        NeonWalRecord::ClogSetAborted { xids } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::Clog,
                "ClogSetAborted record with unexpected key {key}"
            );
            for &xid in xids {
                let pageno = xid / pg_constants::CLOG_XACTS_PER_PAGE;
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

                // Check that we're modifying the correct CLOG block.
                assert!(
                    segno == expected_segno,
                    "ClogSetAborted record for XID {xid} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "ClogSetAborted record for XID {xid} with unexpected key {key}"
                );

                transaction_id_set_status(xid, pg_constants::TRANSACTION_STATUS_ABORTED, page);
            }
        }
        NeonWalRecord::MultixactOffsetCreate { mid, moff } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactOffsets,
                "MultixactOffsetCreate record with unexpected key {key}"
            );
            // Compute the block and offset to modify.
            // See RecordNewMultiXact in PostgreSQL sources. This record is only made for
            // Postgres 14 to 18, which share the 4-byte layout.
            let pg = PgMajorVersion::PG18;
            let pageno = mx_offset_to_page(pg, *mid as u64);
            let entry_size = mx_offset_entry_size(pg);
            let offset = mx_offset_to_entry(pg, *mid as u64) as usize * entry_size;

            // Check that we're modifying the correct multixact-offsets block.
            let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
            let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
            assert!(
                segno == expected_segno,
                "MultiXactOffsetsCreate record for multi-xid {mid} with unexpected key {key}"
            );
            assert!(
                blknum == expected_blknum,
                "MultiXactOffsetsCreate record for multi-xid {mid} with unexpected key {key}"
            );

            LittleEndian::write_u32(&mut page[offset..offset + entry_size], *moff);
        }
        NeonWalRecord::MultixactMembersCreate { moff, members } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactMembers,
                "MultixactMembersCreate record with unexpected key {key}"
            );
            for (i, member) in members.iter().enumerate() {
                let offset = moff + i as u32;

                // Compute the block and offset to modify.
                // See RecordNewMultiXact in PostgreSQL sources.
                let pageno = offset / pg_constants::MULTIXACT_MEMBERS_PER_PAGE as u32;
                let memberoff = mx_offset_to_member_offset(offset);
                let flagsoff = mx_offset_to_flags_offset(offset);
                let bshift = mx_offset_to_flags_bitshift(offset);

                // Check that we're modifying the correct multixact-members block.
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
                assert!(
                    segno == expected_segno,
                    "MultiXactMembersCreate record for offset {moff} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "MultiXactMembersCreate record for offset {moff} with unexpected key {key}"
                );

                let mut flagsval = LittleEndian::read_u32(&page[flagsoff..flagsoff + 4]);
                flagsval &= !(((1 << pg_constants::MXACT_MEMBER_BITS_PER_XACT) - 1) << bshift);
                flagsval |= member.status << bshift;
                LittleEndian::write_u32(&mut page[flagsoff..flagsoff + 4], flagsval);
                LittleEndian::write_u32(&mut page[memberoff..memberoff + 4], member.xid);
            }
        }
        NeonWalRecord::MultixactOffsetCreate64 { mid, moff } => {
            // Postgres 19 and later: the offsets are 64 bits wide, 1024 to a page.
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactOffsets,
                "MultixactOffsetCreate64 record with unexpected key {key}"
            );
            let pg = PgMajorVersion::PG19;
            let pageno = mx_offset_to_page(pg, *mid as u64);
            let entry_size = mx_offset_entry_size(pg);
            let offset = mx_offset_to_entry(pg, *mid as u64) as usize * entry_size;

            let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
            let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
            assert!(
                segno == expected_segno,
                "MultiXactOffsetsCreate64 record for multi-xid {mid} with unexpected key {key}"
            );
            assert!(
                blknum == expected_blknum,
                "MultiXactOffsetsCreate64 record for multi-xid {mid} with unexpected key {key}"
            );

            LittleEndian::write_u64(&mut page[offset..offset + entry_size], *moff);
        }
        NeonWalRecord::MultixactMembersCreate64 { moff, members } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactMembers,
                "MultixactMembersCreate64 record with unexpected key {key}"
            );
            for (i, member) in members.iter().enumerate() {
                let offset = moff + i as u64;

                let pageno =
                    u32::try_from(offset / pg_constants::MULTIXACT_MEMBERS_PER_PAGE as u64)
                        .context("multixact members page above u32")?;
                let memberoff = v19_mx_offset_to_member_offset(offset);
                let flagsoff = v19_mx_offset_to_flags_offset(offset);
                let bshift = v19_mx_offset_to_flags_bitshift(offset);

                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
                assert!(
                    segno == expected_segno,
                    "MultiXactMembersCreate64 record for offset {moff} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "MultiXactMembersCreate64 record for offset {moff} with unexpected key {key}"
                );

                let mut flagsval = LittleEndian::read_u32(&page[flagsoff..flagsoff + 4]);
                flagsval &= !(((1 << pg_constants::MXACT_MEMBER_BITS_PER_XACT) - 1) << bshift);
                flagsval |= member.status << bshift;
                LittleEndian::write_u32(&mut page[flagsoff..flagsoff + 4], flagsval);
                LittleEndian::write_u32(&mut page[memberoff..memberoff + 4], member.xid);
            }
        }
        NeonWalRecord::AuxFile { .. } => {
            // No-op: this record will never be created in aux v2.
            warn!("AuxFile record should not be created in aux v2");
        }
        #[cfg(feature = "testing")]
        NeonWalRecord::Test {
            append,
            clear,
            will_init,
            only_if,
        } => {
            use bytes::BufMut;
            if *will_init {
                assert!(*clear, "init record must be clear to ensure correctness");
                assert!(
                    page.is_empty(),
                    "init record must be the first entry to ensure correctness"
                );
            }
            if *clear {
                page.clear();
            }
            if let Some(only_if) = only_if {
                if page != only_if.as_bytes() {
                    return Err(anyhow::anyhow!(
                        "the current image does not match the expected image, cannot append"
                    ));
                }
            }
            page.put_slice(append.as_bytes());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use byteorder::{ByteOrder, LittleEndian};
    use bytes::BytesMut;
    use pageserver_api::key::slru_block_to_key;
    use pageserver_api::reltag::SlruKind;
    use postgres_ffi::BLCKSZ;
    use postgres_ffi::walrecord::MultiXactMember;
    use utils::lsn::Lsn;
    use wal_decoder::models::record::NeonWalRecord;

    use super::apply_in_neon;

    fn zero_page() -> BytesMut {
        BytesMut::zeroed(BLCKSZ as usize)
    }

    /// 19's offsets are 8 bytes, 1024 to a page. Multixid 33797 is entry 5 of page 33
    /// (segment 1, block 1); the 64-bit offset 0x1_0000_0400 is written there whole.
    #[test]
    fn offset_create64_writes_8_byte_entry() {
        let moff: u64 = 0x1_0000_0400;
        let rec = NeonWalRecord::MultixactOffsetCreate64 {
            mid: 33 * 1024 + 5,
            moff,
        };
        let key = slru_block_to_key(SlruKind::MultiXactOffsets, 1, 1);
        let mut page = zero_page();
        apply_in_neon(&rec, Lsn(0x10), key, &mut page).unwrap();
        assert_eq!(LittleEndian::read_u64(&page[40..48]), moff);
        assert!(page[..40].iter().chain(&page[48..]).all(|b| *b == 0));
    }

    /// The same multixid with 18's 4-byte entries is entry 1029 of page 16 (segment 0,
    /// block 16); the 32-bit record is unchanged.
    #[test]
    fn offset_create_keeps_4_byte_entry() {
        let rec = NeonWalRecord::MultixactOffsetCreate {
            mid: 33 * 1024 + 5,
            moff: 0x0000_0400,
        };
        let key = slru_block_to_key(SlruKind::MultiXactOffsets, 0, 16);
        let mut page = zero_page();
        apply_in_neon(&rec, Lsn(0x10), key, &mut page).unwrap();
        assert_eq!(LittleEndian::read_u32(&page[1029 * 4..1029 * 4 + 4]), 0x400);
        assert_eq!(page.iter().filter(|b| **b != 0).count(), 1);
    }

    /// A 64-bit offset record must land on 19's page and block, not 18's.
    #[test]
    #[should_panic(expected = "MultiXactOffsetsCreate64 record for multi-xid 33797")]
    fn offset_create64_refuses_the_18_page() {
        let rec = NeonWalRecord::MultixactOffsetCreate64 {
            mid: 33 * 1024 + 5,
            moff: 0x1_0000_0400,
        };
        let key = slru_block_to_key(SlruKind::MultiXactOffsets, 0, 16);
        let mut page = zero_page();
        let _ = apply_in_neon(&rec, Lsn(0x10), key, &mut page);
    }

    /// Members at the 64-bit offset 0x1_0000_0400: members page 2625286 (segment 82040,
    /// block 6), flags word at 2120 and xids from 2124.
    #[test]
    fn members_create64_above_u32_max() {
        let rec = NeonWalRecord::MultixactMembersCreate64 {
            moff: 0x1_0000_0400,
            members: vec![
                MultiXactMember {
                    xid: 1000,
                    status: 2,
                },
                MultiXactMember {
                    xid: 1001,
                    status: 5,
                },
            ],
        };
        let key = slru_block_to_key(SlruKind::MultiXactMembers, 82040, 6);
        let mut page = zero_page();
        apply_in_neon(&rec, Lsn(0x10), key, &mut page).unwrap();
        assert_eq!(LittleEndian::read_u32(&page[2120..2124]), 2 | (5 << 8));
        assert_eq!(LittleEndian::read_u32(&page[2124..2128]), 1000);
        assert_eq!(LittleEndian::read_u32(&page[2128..2132]), 1001);
        assert_eq!(page.iter().filter(|b| **b != 0).count(), 2 + 2 + 2);
    }
}
