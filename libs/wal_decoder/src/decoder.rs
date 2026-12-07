//! This module contains logic for decoding and interpreting
//! raw bytes which represent a raw Postgres WAL record.

use std::collections::HashMap;

use bytes::{Buf, Bytes};
use pageserver_api::key::rel_block_to_key;
use pageserver_api::reltag::{RelTag, SlruKind};
use pageserver_api::shard::ShardIdentity;
use postgres_ffi::walrecord::*;
use postgres_ffi::{PgMajorVersion, pg_constants};
use postgres_ffi_types::forknum::{MAIN_FORKNUM, VISIBILITYMAP_FORKNUM};
use utils::lsn::Lsn;

use crate::models::*;
use crate::serialized_batch::SerializedValueBatch;

impl InterpretedWalRecord {
    /// Decode and interpreted raw bytes which represent one Postgres WAL record.
    /// Data blocks which do not match any of the provided shard identities are filtered out.
    /// Shard 0 is a special case since it tracks all relation sizes. We only give it
    /// the keys that are being written as that is enough for updating relation sizes.
    pub fn from_bytes_filtered(
        buf: Bytes,
        shards: &[ShardIdentity],
        next_record_lsn: Lsn,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<HashMap<ShardIdentity, InterpretedWalRecord>> {
        let mut decoded = DecodedWALRecord::default();
        decode_wal_record(buf, &mut decoded, pg_version)?;
        let xid = decoded.xl_xid;

        let flush_uncommitted = if decoded.is_dbase_create_copy(pg_version) {
            FlushUncommittedRecords::Yes
        } else {
            FlushUncommittedRecords::No
        };

        let mut shard_records: HashMap<ShardIdentity, InterpretedWalRecord> =
            HashMap::with_capacity(shards.len());
        for shard in shards {
            shard_records.insert(
                *shard,
                InterpretedWalRecord {
                    metadata_record: None,
                    batch: SerializedValueBatch::default(),
                    next_record_lsn,
                    flush_uncommitted,
                    xid,
                },
            );
        }

        MetadataRecord::from_decoded_filtered(
            &decoded,
            &mut shard_records,
            next_record_lsn,
            pg_version,
        )?;
        SerializedValueBatch::from_decoded_filtered(
            decoded,
            &mut shard_records,
            next_record_lsn,
            pg_version,
        )?;

        Ok(shard_records)
    }
}

impl MetadataRecord {
    /// Populates the given `shard_records` with metadata records from this WAL record, if any,
    /// discarding those belonging to other shards.
    ///
    /// Only metadata records relevant for the given shards is emitted. Currently, most metadata
    /// records are broadcast to all shards for simplicity, but this should be improved.
    fn from_decoded_filtered(
        decoded: &DecodedWALRecord,
        shard_records: &mut HashMap<ShardIdentity, InterpretedWalRecord>,
        next_record_lsn: Lsn,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<()> {
        // Note: this doesn't actually copy the bytes since
        // the [`Bytes`] type implements it via a level of indirection.
        let mut buf = decoded.record.clone();
        buf.advance(decoded.main_data_offset);

        // First, generate metadata records from the decoded WAL record.
        let metadata_record = match decoded.xl_rmid {
            pg_constants::RM_HEAP_ID | pg_constants::RM_HEAP2_ID => {
                Self::decode_heapam_record(&mut buf, decoded, pg_version)?
            }
            pg_constants::RM_NEON_ID => Self::decode_neonmgr_record(&mut buf, decoded, pg_version)?,
            // Handle other special record types
            pg_constants::RM_SMGR_ID => Self::decode_smgr_record(&mut buf, decoded)?,
            pg_constants::RM_DBASE_ID => Self::decode_dbase_record(&mut buf, decoded, pg_version)?,
            pg_constants::RM_TBLSPC_ID => {
                tracing::trace!("XLOG_TBLSPC_CREATE/DROP is not handled yet");
                None
            }
            pg_constants::RM_CLOG_ID => Self::decode_clog_record(&mut buf, decoded, pg_version)?,
            pg_constants::RM_XACT_ID => {
                Self::decode_xact_record(&mut buf, decoded, next_record_lsn, pg_version)?
            }
            pg_constants::RM_MULTIXACT_ID => {
                Self::decode_multixact_record(&mut buf, decoded, pg_version)?
            }
            pg_constants::RM_RELMAP_ID => Self::decode_relmap_record(&mut buf, decoded)?,
            // This is an odd duck. It needs to go to all shards.
            // Since it uses the checkpoint image (that's initialized from CHECKPOINT_KEY
            // in WalIngest::new), we have to send the whole DecodedWalRecord::record to
            // the pageserver and decode it there.
            //
            // Alternatively, one can make the checkpoint part of the subscription protocol
            // to the pageserver. This should work fine, but can be done at a later point.
            pg_constants::RM_XLOG_ID => {
                Self::decode_xlog_record(&mut buf, decoded, next_record_lsn, pg_version)?
            }
            pg_constants::RM_LOGICALMSG_ID => {
                Self::decode_logical_message_record(&mut buf, decoded)?
            }
            pg_constants::RM_STANDBY_ID => Self::decode_standby_record(&mut buf, decoded)?,
            pg_constants::RM_REPLORIGIN_ID => Self::decode_replorigin_record(&mut buf, decoded)?,
            _unexpected => {
                // TODO: consider failing here instead of blindly doing something without
                // understanding the protocol
                None
            }
        };

        // Next, filter the metadata record by shard.
        for (shard, record) in shard_records.iter_mut() {
            match metadata_record {
                Some(
                    MetadataRecord::Heapam(HeapamRecord::ClearVmBits(ref clear_vm_bits))
                    | MetadataRecord::Neonrmgr(NeonrmgrRecord::ClearVmBits(ref clear_vm_bits)),
                ) => {
                    // Route VM page updates to the shards that own them. VM pages are stored in the VM fork
                    // of the main relation. These are sharded and managed just like regular relation pages.
                    // See: https://github.com/neondatabase/neon/issues/9855
                    let is_local_vm_page = |heap_blk| {
                        let vm_blk = pg_constants::HEAPBLK_TO_MAPBLOCK(heap_blk);
                        shard.is_key_local(&rel_block_to_key(clear_vm_bits.vm_rel, vm_blk))
                    };
                    // Send the old and new VM page updates to their respective shards.
                    let updated_old_heap_blkno = clear_vm_bits
                        .old_heap_blkno
                        .filter(|&blkno| is_local_vm_page(blkno));
                    let updated_new_heap_blkno = clear_vm_bits
                        .new_heap_blkno
                        .filter(|&blkno| is_local_vm_page(blkno));
                    // If neither VM page belongs to this shard, discard the record.
                    if updated_old_heap_blkno.is_some() || updated_new_heap_blkno.is_some() {
                        // Clone the record and update it for the current shard.
                        let mut for_shard = metadata_record.clone();
                        match for_shard {
                            Some(
                                MetadataRecord::Heapam(HeapamRecord::ClearVmBits(
                                    ref mut clear_vm_bits,
                                ))
                                | MetadataRecord::Neonrmgr(NeonrmgrRecord::ClearVmBits(
                                    ref mut clear_vm_bits,
                                )),
                            ) => {
                                clear_vm_bits.old_heap_blkno = updated_old_heap_blkno;
                                clear_vm_bits.new_heap_blkno = updated_new_heap_blkno;
                                record.metadata_record = for_shard;
                            }
                            _ => {
                                unreachable!("for_shard is a clone of what we checked above")
                            }
                        }
                    }
                }
                Some(MetadataRecord::LogicalMessage(LogicalMessageRecord::Put(_))) => {
                    // Filter LogicalMessage records (AUX files) to only be stored on shard zero
                    if shard.is_shard_zero() {
                        record.metadata_record = metadata_record;
                        // No other shards should receive this record, so we stop traversing shards early.
                        break;
                    }
                }
                _ => {
                    // All other metadata records are sent to all shards.
                    record.metadata_record = metadata_record.clone();
                }
            }
        }

        Ok(())
    }

    fn decode_heapam_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        // Handle VM bit updates that are implicitly part of heap records.

        // First, look at the record to determine which VM bits need
        // to be cleared. If either of these variables is set, we
        // need to clear the corresponding bits in the visibility map.
        let mut new_heap_blkno: Option<u32> = None;
        let mut old_heap_blkno: Option<u32> = None;
        let mut flags = pg_constants::VISIBILITYMAP_VALID_BITS;

        match pg_version {
            PgMajorVersion::PG14 => {
                if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                    if info == pg_constants::XLOG_HEAP_INSERT {
                        let xlrec = v14::XlHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_DELETE {
                        let xlrec = v14::XlHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_UPDATE
                        || info == pg_constants::XLOG_HEAP_HOT_UPDATE
                    {
                        let xlrec = v14::XlHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks.last().unwrap().blkno);
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            // PostgreSQL only uses XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED on a
                            // non-HOT update where the new tuple goes to different page than
                            // the old one. Otherwise, only XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED is
                            // set.
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_LOCK {
                        let xlrec = v14::XlHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;
                    if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
                        let xlrec = v14::XlHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
                        let xlrec = v14::XlHeapLockUpdated::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else {
                    anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
                }
            }
            PgMajorVersion::PG15 => {
                if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                    if info == pg_constants::XLOG_HEAP_INSERT {
                        let xlrec = v15::XlHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_DELETE {
                        let xlrec = v15::XlHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_UPDATE
                        || info == pg_constants::XLOG_HEAP_HOT_UPDATE
                    {
                        let xlrec = v15::XlHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks.last().unwrap().blkno);
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            // PostgreSQL only uses XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED on a
                            // non-HOT update where the new tuple goes to different page than
                            // the old one. Otherwise, only XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED is
                            // set.
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_LOCK {
                        let xlrec = v15::XlHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;
                    if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
                        let xlrec = v15::XlHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
                        let xlrec = v15::XlHeapLockUpdated::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else {
                    anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
                }
            }
            PgMajorVersion::PG16 => {
                if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                    if info == pg_constants::XLOG_HEAP_INSERT {
                        let xlrec = v16::XlHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_DELETE {
                        let xlrec = v16::XlHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_UPDATE
                        || info == pg_constants::XLOG_HEAP_HOT_UPDATE
                    {
                        let xlrec = v16::XlHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks.last().unwrap().blkno);
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            // PostgreSQL only uses XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED on a
                            // non-HOT update where the new tuple goes to different page than
                            // the old one. Otherwise, only XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED is
                            // set.
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_LOCK {
                        let xlrec = v16::XlHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;
                    if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
                        let xlrec = v16::XlHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
                        let xlrec = v16::XlHeapLockUpdated::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else {
                    anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
                }
            }
            PgMajorVersion::PG17 => {
                if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                    if info == pg_constants::XLOG_HEAP_INSERT {
                        let xlrec = v17::XlHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_DELETE {
                        let xlrec = v17::XlHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_UPDATE
                        || info == pg_constants::XLOG_HEAP_HOT_UPDATE
                    {
                        let xlrec = v17::XlHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks.last().unwrap().blkno);
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            // PostgreSQL only uses XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED on a
                            // non-HOT update where the new tuple goes to different page than
                            // the old one. Otherwise, only XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED is
                            // set.
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_LOCK {
                        let xlrec = v17::XlHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;
                    if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
                        let xlrec = v17::XlHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
                        let xlrec = v17::XlHeapLockUpdated::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else {
                    anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
                }
            }
            PgMajorVersion::PG18 => {
                // Neon computes emit insert, multi_insert, delete, update,
                // hot_update and lock as RM_NEON records (see
                // decode_neonmgr_record), so the RM_HEAP / RM_HEAP2 arms below
                // only see vanilla 18 WAL. Vanilla 18 registers the VM page as
                // an extra block (HEAP_*_BLKREF_VM*); its data would be stored
                // as heap redo on a VM page and clash with ClearVmBits, so such
                // records are refused. Block ids are taken from the record,
                // never from the position in `decoded.blocks`.
                use postgres_ffi::v18::bindings as b18;

                if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                    if info == pg_constants::XLOG_HEAP_INSERT {
                        reject_vm_blocks(decoded, "XLOG_HEAP_INSERT")?;
                        let xlrec = v18::XlHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno =
                                Some(heap_blkno(decoded, b18::HEAP_INSERT_BLKREF_HEAP)?);
                        }
                    } else if info == pg_constants::XLOG_HEAP_DELETE {
                        reject_vm_blocks(decoded, "XLOG_HEAP_DELETE")?;
                        let xlrec = v18::XlHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno =
                                Some(heap_blkno(decoded, b18::HEAP_DELETE_BLKREF_HEAP)?);
                        }
                    } else if info == pg_constants::XLOG_HEAP_UPDATE
                        || info == pg_constants::XLOG_HEAP_HOT_UPDATE
                    {
                        reject_vm_blocks(decoded, "XLOG_HEAP_UPDATE")?;
                        let xlrec = v18::XlHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        let new_blkno = heap_blkno(decoded, b18::HEAP_UPDATE_BLKREF_HEAP_NEW)?;
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            // The old heap block is only registered when it
                            // differs from the new one.
                            old_heap_blkno = Some(
                                heap_blkno(decoded, b18::HEAP_UPDATE_BLKREF_HEAP_OLD)
                                    .unwrap_or(new_blkno),
                            );
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(new_blkno);
                        }
                    } else if info == pg_constants::XLOG_HEAP_LOCK {
                        reject_vm_blocks(decoded, "XLOG_HEAP_LOCK")?;
                        let xlrec = v18::XlHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(heap_blkno(decoded, b18::HEAP_LOCK_BLKREF_HEAP)?);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
                    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;
                    if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
                        reject_vm_blocks(decoded, "XLOG_HEAP2_MULTI_INSERT")?;
                        let xlrec = v18::XlHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno =
                                Some(heap_blkno(decoded, b18::HEAP_MULTI_INSERT_BLKREF_HEAP)?);
                        }
                    } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
                        // Emitted by Neon computes. Like in 17 it registers
                        // only the heap page, as block 0, on the fork.
                        reject_vm_blocks(decoded, "XLOG_HEAP2_LOCK_UPDATED")?;
                        let xlrec = v18::XlHeapLockUpdated::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(heap_blkno(decoded, 0)?);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                } else {
                    anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
                }
            }
            PgMajorVersion::PG19 => {
                (new_heap_blkno, old_heap_blkno, flags) =
                    decode_heapam_vm_clears_v19(buf, decoded)?;
            }
        }

        if new_heap_blkno.is_some() || old_heap_blkno.is_some() {
            let vm_rel = RelTag {
                forknum: VISIBILITYMAP_FORKNUM,
                spcnode: decoded.blocks[0].rnode_spcnode,
                dbnode: decoded.blocks[0].rnode_dbnode,
                relnode: decoded.blocks[0].rnode_relnode,
            };

            Ok(Some(MetadataRecord::Heapam(HeapamRecord::ClearVmBits(
                ClearVmBits {
                    new_heap_blkno,
                    old_heap_blkno,
                    vm_rel,
                    flags,
                },
            ))))
        } else {
            Ok(None)
        }
    }

    fn decode_neonmgr_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        // Handle VM bit updates that are implicitly part of heap records.

        // First, look at the record to determine which VM bits need
        // to be cleared. If either of these variables is set, we
        // need to clear the corresponding bits in the visibility map.
        let mut new_heap_blkno: Option<u32> = None;
        let mut old_heap_blkno: Option<u32> = None;
        let mut flags = pg_constants::VISIBILITYMAP_VALID_BITS;

        assert_eq!(decoded.xl_rmid, pg_constants::RM_NEON_ID);

        match pg_version {
            // neon_xlog.h is byte-identical in the v16, v17, v18 and v19 forks.
            PgMajorVersion::PG16
            | PgMajorVersion::PG17
            | PgMajorVersion::PG18
            | PgMajorVersion::PG19 => {
                let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

                // RM_NEON heap records register the heap page(s) only: block
                // 0 (new) and, for an update to another page, block 1 (old).
                // VM bits are cleared from the XLH_*_CLEARED flags. A VM block
                // here means a record format we don't know (the update's old
                // heap block below would be wrong), so fail ingestion.
                reject_vm_blocks(decoded, "RM_NEON")?;

                match info {
                    pg_constants::XLOG_NEON_HEAP_INSERT => {
                        let xlrec = v17::rm_neon::XlNeonHeapInsert::decode(buf);
                        assert_eq!(0, buf.remaining());
                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    }
                    pg_constants::XLOG_NEON_HEAP_DELETE => {
                        let xlrec = v17::rm_neon::XlNeonHeapDelete::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    }
                    pg_constants::XLOG_NEON_HEAP_UPDATE
                    | pg_constants::XLOG_NEON_HEAP_HOT_UPDATE => {
                        let xlrec = v17::rm_neon::XlNeonHeapUpdate::decode(buf);
                        // the size of tuple data is inferred from the size of the record.
                        // we can't validate the remaining number of bytes without parsing
                        // the tuple data.
                        if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks.last().unwrap().blkno);
                        }
                        if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                            // PostgreSQL only uses XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED on a
                            // non-HOT update where the new tuple goes to different page than
                            // the old one. Otherwise, only XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED is
                            // set.
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    }
                    pg_constants::XLOG_NEON_HEAP_MULTI_INSERT => {
                        let xlrec = v17::rm_neon::XlNeonHeapMultiInsert::decode(buf);

                        let offset_array_len =
                            if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                                0
                            } else {
                                size_of::<u16>() * xlrec.ntuples as usize
                            };
                        assert_eq!(offset_array_len, buf.remaining());

                        if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                            new_heap_blkno = Some(decoded.blocks[0].blkno);
                        }
                    }
                    pg_constants::XLOG_NEON_HEAP_LOCK => {
                        let xlrec = v17::rm_neon::XlNeonHeapLock::decode(buf);
                        if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                            old_heap_blkno = Some(decoded.blocks[0].blkno);
                            flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
                        }
                    }
                    info => anyhow::bail!("Unknown WAL record type for Neon RMGR: {}", info),
                }
            }
            PgMajorVersion::PG15 | PgMajorVersion::PG14 => anyhow::bail!(
                "Neon RMGR has no known compatibility with PostgreSQL version {}",
                pg_version
            ),
        }

        if new_heap_blkno.is_some() || old_heap_blkno.is_some() {
            let vm_rel = RelTag {
                forknum: VISIBILITYMAP_FORKNUM,
                spcnode: decoded.blocks[0].rnode_spcnode,
                dbnode: decoded.blocks[0].rnode_dbnode,
                relnode: decoded.blocks[0].rnode_relnode,
            };

            Ok(Some(MetadataRecord::Neonrmgr(NeonrmgrRecord::ClearVmBits(
                ClearVmBits {
                    new_heap_blkno,
                    old_heap_blkno,
                    vm_rel,
                    flags,
                },
            ))))
        } else {
            Ok(None)
        }
    }

    fn decode_smgr_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        if info == pg_constants::XLOG_SMGR_CREATE {
            let create = XlSmgrCreate::decode(buf);
            let rel = RelTag {
                spcnode: create.rnode.spcnode,
                dbnode: create.rnode.dbnode,
                relnode: create.rnode.relnode,
                forknum: create.forknum,
            };

            return Ok(Some(MetadataRecord::Smgr(SmgrRecord::Create(SmgrCreate {
                rel,
            }))));
        } else if info == pg_constants::XLOG_SMGR_TRUNCATE {
            let truncate = XlSmgrTruncate::decode(buf);
            return Ok(Some(MetadataRecord::Smgr(SmgrRecord::Truncate(truncate))));
        }

        Ok(None)
    }

    fn decode_dbase_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        // TODO: Refactor this to avoid the duplication between postgres versions.

        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        tracing::debug!(%info, %pg_version, "handle RM_DBASE_ID");

        match pg_version {
            PgMajorVersion::PG14 => {
                if info == postgres_ffi::v14::bindings::XLOG_DBASE_CREATE {
                    let createdb = XlCreateDatabase::decode(buf);
                    tracing::debug!("XLOG_DBASE_CREATE v14");

                    let record = MetadataRecord::Dbase(DbaseRecord::Create(DbaseCreate {
                        db_id: createdb.db_id,
                        tablespace_id: createdb.tablespace_id,
                        src_db_id: createdb.src_db_id,
                        src_tablespace_id: createdb.src_tablespace_id,
                    }));

                    return Ok(Some(record));
                } else if info == postgres_ffi::v14::bindings::XLOG_DBASE_DROP {
                    let dropdb = XlDropDatabase::decode(buf);

                    let record = MetadataRecord::Dbase(DbaseRecord::Drop(DbaseDrop {
                        db_id: dropdb.db_id,
                        tablespace_ids: dropdb.tablespace_ids,
                    }));

                    return Ok(Some(record));
                }
            }
            PgMajorVersion::PG15 => {
                if info == postgres_ffi::v15::bindings::XLOG_DBASE_CREATE_WAL_LOG {
                    tracing::debug!("XLOG_DBASE_CREATE_WAL_LOG: noop");
                } else if info == postgres_ffi::v15::bindings::XLOG_DBASE_CREATE_FILE_COPY {
                    // The XLOG record was renamed between v14 and v15,
                    // but the record format is the same.
                    // So we can reuse XlCreateDatabase here.
                    tracing::debug!("XLOG_DBASE_CREATE_FILE_COPY");

                    let createdb = XlCreateDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Create(DbaseCreate {
                        db_id: createdb.db_id,
                        tablespace_id: createdb.tablespace_id,
                        src_db_id: createdb.src_db_id,
                        src_tablespace_id: createdb.src_tablespace_id,
                    }));

                    return Ok(Some(record));
                } else if info == postgres_ffi::v15::bindings::XLOG_DBASE_DROP {
                    let dropdb = XlDropDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Drop(DbaseDrop {
                        db_id: dropdb.db_id,
                        tablespace_ids: dropdb.tablespace_ids,
                    }));

                    return Ok(Some(record));
                }
            }
            PgMajorVersion::PG16 => {
                if info == postgres_ffi::v16::bindings::XLOG_DBASE_CREATE_WAL_LOG {
                    tracing::debug!("XLOG_DBASE_CREATE_WAL_LOG: noop");
                } else if info == postgres_ffi::v16::bindings::XLOG_DBASE_CREATE_FILE_COPY {
                    // The XLOG record was renamed between v14 and v15,
                    // but the record format is the same.
                    // So we can reuse XlCreateDatabase here.
                    tracing::debug!("XLOG_DBASE_CREATE_FILE_COPY");

                    let createdb = XlCreateDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Create(DbaseCreate {
                        db_id: createdb.db_id,
                        tablespace_id: createdb.tablespace_id,
                        src_db_id: createdb.src_db_id,
                        src_tablespace_id: createdb.src_tablespace_id,
                    }));

                    return Ok(Some(record));
                } else if info == postgres_ffi::v16::bindings::XLOG_DBASE_DROP {
                    let dropdb = XlDropDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Drop(DbaseDrop {
                        db_id: dropdb.db_id,
                        tablespace_ids: dropdb.tablespace_ids,
                    }));

                    return Ok(Some(record));
                }
            }
            PgMajorVersion::PG17 => {
                if info == postgres_ffi::v17::bindings::XLOG_DBASE_CREATE_WAL_LOG {
                    tracing::debug!("XLOG_DBASE_CREATE_WAL_LOG: noop");
                } else if info == postgres_ffi::v17::bindings::XLOG_DBASE_CREATE_FILE_COPY {
                    // The XLOG record was renamed between v14 and v15,
                    // but the record format is the same.
                    // So we can reuse XlCreateDatabase here.
                    tracing::debug!("XLOG_DBASE_CREATE_FILE_COPY");

                    let createdb = XlCreateDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Create(DbaseCreate {
                        db_id: createdb.db_id,
                        tablespace_id: createdb.tablespace_id,
                        src_db_id: createdb.src_db_id,
                        src_tablespace_id: createdb.src_tablespace_id,
                    }));

                    return Ok(Some(record));
                } else if info == postgres_ffi::v17::bindings::XLOG_DBASE_DROP {
                    let dropdb = XlDropDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Drop(DbaseDrop {
                        db_id: dropdb.db_id,
                        tablespace_ids: dropdb.tablespace_ids,
                    }));

                    return Ok(Some(record));
                }
            }
            // dbcommands_xlog.h is unchanged from 17 in 18 and 19, and so are
            // the XLOG_DBASE_* values.
            PgMajorVersion::PG18 | PgMajorVersion::PG19 => {
                if info == postgres_ffi::v18::bindings::XLOG_DBASE_CREATE_WAL_LOG {
                    tracing::debug!("XLOG_DBASE_CREATE_WAL_LOG: noop");
                } else if info == postgres_ffi::v18::bindings::XLOG_DBASE_CREATE_FILE_COPY {
                    tracing::debug!("XLOG_DBASE_CREATE_FILE_COPY");

                    let createdb = XlCreateDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Create(DbaseCreate {
                        db_id: createdb.db_id,
                        tablespace_id: createdb.tablespace_id,
                        src_db_id: createdb.src_db_id,
                        src_tablespace_id: createdb.src_tablespace_id,
                    }));

                    return Ok(Some(record));
                } else if info == postgres_ffi::v18::bindings::XLOG_DBASE_DROP {
                    let dropdb = XlDropDatabase::decode(buf);
                    let record = MetadataRecord::Dbase(DbaseRecord::Drop(DbaseDrop {
                        db_id: dropdb.db_id,
                        tablespace_ids: dropdb.tablespace_ids,
                    }));

                    return Ok(Some(record));
                }
            }
        }

        Ok(None)
    }

    fn decode_clog_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & !pg_constants::XLR_INFO_MASK;

        if info == pg_constants::CLOG_ZEROPAGE {
            let pageno = if pg_version < PgMajorVersion::PG17 {
                buf.get_u32_le()
            } else {
                buf.get_u64_le() as u32
            };
            let segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
            let rpageno = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

            Ok(Some(MetadataRecord::Clog(ClogRecord::ZeroPage(
                ClogZeroPage { segno, rpageno },
            ))))
        } else {
            assert_eq!(info, pg_constants::CLOG_TRUNCATE);
            let xlrec = XlClogTruncate::decode(buf, pg_version);

            Ok(Some(MetadataRecord::Clog(ClogRecord::Truncate(
                ClogTruncate {
                    pageno: xlrec.pageno,
                    oldest_xid: xlrec.oldest_xid,
                    oldest_xid_db: xlrec.oldest_xid_db,
                },
            ))))
        }
    }

    fn decode_xact_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        lsn: Lsn,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLOG_XACT_OPMASK;
        let origin_id = decoded.origin_id;
        let xl_xid = decoded.xl_xid;

        if info == pg_constants::XLOG_XACT_COMMIT {
            let parsed =
                XlXactParsedRecord::decode(buf, decoded.xl_xid, decoded.xl_info, pg_version);
            return Ok(Some(MetadataRecord::Xact(XactRecord::Commit(XactCommon {
                parsed,
                origin_id,
                xl_xid,
                lsn,
            }))));
        } else if info == pg_constants::XLOG_XACT_ABORT {
            let parsed =
                XlXactParsedRecord::decode(buf, decoded.xl_xid, decoded.xl_info, pg_version);
            return Ok(Some(MetadataRecord::Xact(XactRecord::Abort(XactCommon {
                parsed,
                origin_id,
                xl_xid,
                lsn,
            }))));
        } else if info == pg_constants::XLOG_XACT_COMMIT_PREPARED {
            let parsed =
                XlXactParsedRecord::decode(buf, decoded.xl_xid, decoded.xl_info, pg_version);
            return Ok(Some(MetadataRecord::Xact(XactRecord::CommitPrepared(
                XactCommon {
                    parsed,
                    origin_id,
                    xl_xid,
                    lsn,
                },
            ))));
        } else if info == pg_constants::XLOG_XACT_ABORT_PREPARED {
            let parsed =
                XlXactParsedRecord::decode(buf, decoded.xl_xid, decoded.xl_info, pg_version);
            return Ok(Some(MetadataRecord::Xact(XactRecord::AbortPrepared(
                XactCommon {
                    parsed,
                    origin_id,
                    xl_xid,
                    lsn,
                },
            ))));
        } else if info == pg_constants::XLOG_XACT_PREPARE {
            return Ok(Some(MetadataRecord::Xact(XactRecord::Prepare(
                XactPrepare {
                    xl_xid: decoded.xl_xid,
                    data: Bytes::copy_from_slice(&buf[..]),
                },
            ))));
        }

        Ok(None)
    }

    fn decode_multixact_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;

        if info == pg_constants::XLOG_MULTIXACT_ZERO_OFF_PAGE
            || info == pg_constants::XLOG_MULTIXACT_ZERO_MEM_PAGE
        {
            let pageno = if pg_version < PgMajorVersion::PG17 {
                buf.get_u32_le()
            } else {
                // An int64 since 17. Since 19 a members page follows a 64-bit offset and
                // passes the pageserver's u32 SLRU page numbers beyond ~7e12 members:
                // refuse that rather than zero a wrapped-around, possibly live, page.
                let pageno = buf.get_u64_le();
                u32::try_from(pageno).map_err(|_| {
                    let what = if info == pg_constants::XLOG_MULTIXACT_ZERO_OFF_PAGE {
                        "XLOG_MULTIXACT_ZERO_OFF_PAGE"
                    } else {
                        "XLOG_MULTIXACT_ZERO_MEM_PAGE"
                    };
                    anyhow::anyhow!("{what} record: page number {pageno} does not fit in u32")
                })?
            };
            let segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
            let rpageno = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

            let slru_kind = match info {
                pg_constants::XLOG_MULTIXACT_ZERO_OFF_PAGE => SlruKind::MultiXactOffsets,
                pg_constants::XLOG_MULTIXACT_ZERO_MEM_PAGE => SlruKind::MultiXactMembers,
                _ => unreachable!(),
            };

            return Ok(Some(MetadataRecord::MultiXact(MultiXactRecord::ZeroPage(
                MultiXactZeroPage {
                    slru_kind,
                    segno,
                    rpageno,
                },
            ))));
        } else if info == pg_constants::XLOG_MULTIXACT_CREATE_ID {
            // Since Postgres 19 a MultiXactOffset is 64 bits wide
            if pg_version >= PgMajorVersion::PG19 {
                let xlrec = XlMultiXactCreate64::decode(buf);
                return Ok(Some(MetadataRecord::MultiXact(MultiXactRecord::Create64(
                    xlrec,
                ))));
            }
            let xlrec = XlMultiXactCreate::decode(buf);
            return Ok(Some(MetadataRecord::MultiXact(MultiXactRecord::Create(
                xlrec,
            ))));
        } else if info == pg_constants::XLOG_MULTIXACT_TRUNCATE_ID {
            if pg_version >= PgMajorVersion::PG19 {
                let xlrec = XlMultiXactTruncate64::decode(buf);
                return Ok(Some(MetadataRecord::MultiXact(
                    MultiXactRecord::Truncate64(xlrec),
                )));
            }
            let xlrec = XlMultiXactTruncate::decode(buf);
            return Ok(Some(MetadataRecord::MultiXact(MultiXactRecord::Truncate(
                xlrec,
            ))));
        }

        Ok(None)
    }

    fn decode_relmap_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let update = XlRelmapUpdate::decode(buf);

        let mut buf = decoded.record.clone();
        buf.advance(decoded.main_data_offset);
        // skip xl_relmap_update
        buf.advance(12);

        Ok(Some(MetadataRecord::Relmap(RelmapRecord::Update(
            RelmapUpdate {
                update,
                buf: Bytes::copy_from_slice(&buf[..]),
            },
        ))))
    }

    fn decode_xlog_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
        lsn: Lsn,
        pg_version: PgMajorVersion,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        if pg_version >= PgMajorVersion::PG19 {
            // The record kinds new in 19, and XLOG_CHECKPOINT_REDO, which has
            // data since 19. xlog_redo() does nothing with XLOG_ASSIGN_LSN and
            // XLOG_CHECKPOINT_REDO; the pageserver keeps
            // CheckPoint.logicalDecodingEnabled up to date with
            // XLOG_LOGICAL_DECODING_STATUS_CHANGE.
            let expected_len = match info {
                pg_constants::XLOG_ASSIGN_LSN => {
                    // XLogAssignLSN() registers `int dummy = 0`.
                    check_xlog_data_len(
                        "XLOG_ASSIGN_LSN",
                        decoded,
                        buf,
                        std::mem::size_of::<i32>(),
                    )?;
                    // Nothing for the pageserver to do.
                    return Ok(None);
                }
                pg_constants::XLOG_LOGICAL_DECODING_STATUS_CHANGE => Some((
                    "XLOG_LOGICAL_DECODING_STATUS_CHANGE",
                    std::mem::size_of::<bool>(),
                )),
                postgres_ffi::v19::bindings::XLOG_CHECKPOINT_REDO => Some((
                    "XLOG_CHECKPOINT_REDO",
                    std::mem::size_of::<postgres_ffi::walrecord::v19::XlCheckpointRedo>(),
                )),
                _ => None,
            };
            if let Some((what, len)) = expected_len {
                check_xlog_data_len(what, decoded, buf, len)?;
            }
        }
        Ok(Some(MetadataRecord::Xlog(XlogRecord::Raw(RawXlogRecord {
            info,
            lsn,
            buf: buf.clone(),
        }))))
    }

    fn decode_logical_message_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        if info == pg_constants::XLOG_LOGICAL_MESSAGE {
            let xlrec = XlLogicalMessage::decode(buf);
            let prefix = std::str::from_utf8(&buf[0..xlrec.prefix_size - 1])?;

            #[cfg(feature = "testing")]
            if prefix == "neon-test" {
                return Ok(Some(MetadataRecord::LogicalMessage(
                    LogicalMessageRecord::Failpoint,
                )));
            }

            if let Some(path) = prefix.strip_prefix("neon-file:") {
                let buf_size = xlrec.prefix_size + xlrec.message_size;
                let buf = Bytes::copy_from_slice(&buf[xlrec.prefix_size..buf_size]);
                return Ok(Some(MetadataRecord::LogicalMessage(
                    LogicalMessageRecord::Put(PutLogicalMessage {
                        path: path.to_string(),
                        buf,
                    }),
                )));
            }
        }

        Ok(None)
    }

    fn decode_standby_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        if info == pg_constants::XLOG_RUNNING_XACTS {
            let xlrec = XlRunningXacts::decode(buf);
            return Ok(Some(MetadataRecord::Standby(StandbyRecord::RunningXacts(
                StandbyRunningXacts {
                    oldest_running_xid: xlrec.oldest_running_xid,
                },
            ))));
        }

        Ok(None)
    }

    fn decode_replorigin_record(
        buf: &mut Bytes,
        decoded: &DecodedWALRecord,
    ) -> anyhow::Result<Option<MetadataRecord>> {
        let info = decoded.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
        if info == pg_constants::XLOG_REPLORIGIN_SET {
            let xlrec = XlReploriginSet::decode(buf);
            return Ok(Some(MetadataRecord::Replorigin(ReploriginRecord::Set(
                xlrec,
            ))));
        } else if info == pg_constants::XLOG_REPLORIGIN_DROP {
            let xlrec = XlReploriginDrop::decode(buf);
            return Ok(Some(MetadataRecord::Replorigin(ReploriginRecord::Drop(
                xlrec,
            ))));
        }

        Ok(None)
    }
}

/// Fails if the heap record registers a visibility map block. Neon computes
/// write heap records without one; see decode_heapam_record and
/// decode_neonmgr_record.
fn reject_vm_blocks(decoded: &DecodedWALRecord, what: &str) -> anyhow::Result<()> {
    if let Some(blk) = decoded
        .blocks
        .iter()
        .find(|blk| blk.forknum == VISIBILITYMAP_FORKNUM)
    {
        anyhow::bail!(
            "{what} record (rmgr {}, info {:#04x}) registers visibility map block {} as block id {}; \
             heap records with a VM block reference are not supported",
            decoded.xl_rmid,
            decoded.xl_info,
            blk.blkno,
            blk.block_id
        );
    }
    Ok(())
}

/// Postgres 19 RM_HEAP / RM_HEAP2 records: the (new_heap_blkno,
/// old_heap_blkno, flags) of the VM bits to clear, as on 18.
///
/// Neon computes emit insert, multi_insert, delete, update, hot_update and
/// lock as RM_NEON records (see decode_neonmgr_record), so the RM_HEAP /
/// RM_HEAP2 records here are vanilla 19 WAL, or records the fork keeps
/// (LOCK_UPDATED, the prune records). A VM block is allowed only in the three
/// XLOG_HEAP2_PRUNE_* records (owner decision D1-A, see
/// check_prune_vm_block): their VM block is stored as a Postgres record of
/// the VM page and walredo replays it. Every other heap record with a VM
/// block is refused: its data would be stored as heap redo on a VM page and
/// clash with ClearVmBits. Block ids are taken from the record, never from
/// the position in `decoded.blocks`.
fn decode_heapam_vm_clears_v19(
    buf: &mut Bytes,
    decoded: &DecodedWALRecord,
) -> anyhow::Result<(Option<u32>, Option<u32>, u8)> {
    use postgres_ffi::v19::bindings as b19;
    use postgres_ffi::walrecord::v19;

    let mut new_heap_blkno: Option<u32> = None;
    let mut old_heap_blkno: Option<u32> = None;
    let mut flags = pg_constants::VISIBILITYMAP_VALID_BITS;
    let info = decoded.xl_info & pg_constants::XLOG_HEAP_OPMASK;

    if decoded.xl_rmid == pg_constants::RM_HEAP_ID {
        if info == pg_constants::XLOG_HEAP_INSERT {
            reject_vm_blocks(decoded, "XLOG_HEAP_INSERT")?;
            let xlrec = v19::XlHeapInsert::decode(buf);
            assert_eq!(0, buf.remaining());
            if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                new_heap_blkno = Some(heap_blkno(decoded, b19::HEAP_INSERT_BLKREF_HEAP)?);
            }
        } else if info == pg_constants::XLOG_HEAP_DELETE {
            reject_vm_blocks(decoded, "XLOG_HEAP_DELETE")?;
            let xlrec = v19::XlHeapDelete::decode(buf);
            if (xlrec.flags & pg_constants::XLH_DELETE_ALL_VISIBLE_CLEARED) != 0 {
                new_heap_blkno = Some(heap_blkno(decoded, b19::HEAP_DELETE_BLKREF_HEAP)?);
            }
        } else if info == pg_constants::XLOG_HEAP_UPDATE
            || info == pg_constants::XLOG_HEAP_HOT_UPDATE
        {
            reject_vm_blocks(decoded, "XLOG_HEAP_UPDATE")?;
            let xlrec = v19::XlHeapUpdate::decode(buf);
            let new_blkno = heap_blkno(decoded, b19::HEAP_UPDATE_BLKREF_HEAP_NEW)?;
            if (xlrec.flags & pg_constants::XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED) != 0 {
                // The old heap block is only registered when it differs from
                // the new one.
                old_heap_blkno = Some(
                    heap_blkno(decoded, b19::HEAP_UPDATE_BLKREF_HEAP_OLD).unwrap_or(new_blkno),
                );
            }
            if (xlrec.flags & pg_constants::XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED) != 0 {
                new_heap_blkno = Some(new_blkno);
            }
        } else if info == pg_constants::XLOG_HEAP_LOCK {
            reject_vm_blocks(decoded, "XLOG_HEAP_LOCK")?;
            let xlrec = v19::XlHeapLock::decode(buf);
            if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                old_heap_blkno = Some(heap_blkno(decoded, b19::HEAP_LOCK_BLKREF_HEAP)?);
                flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
            }
        } else {
            reject_vm_blocks(decoded, "RM_HEAP")?;
        }
    } else if decoded.xl_rmid == pg_constants::RM_HEAP2_ID {
        if info == b19::XLOG_HEAP2_PRUNE_ON_ACCESS
            || info == b19::XLOG_HEAP2_PRUNE_VACUUM_SCAN
            || info == b19::XLOG_HEAP2_PRUNE_VACUUM_CLEANUP
        {
            anyhow::ensure!(
                buf.remaining() >= b19::SIZE_OF_HEAP_PRUNE,
                "XLOG_HEAP2_PRUNE record (info {:#04x}) has {} bytes of main data, \
                 shorter than xl_heap_prune",
                decoded.xl_info,
                buf.remaining()
            );
            let xlrec_flags = buf.get_u16_le();
            check_prune_vm_block(decoded, xlrec_flags)?;
            // The VM bits set here reach the VM page through walredo: the
            // record is stored for the VM block too (SerializedValueBatch).
        } else if info == pg_constants::XLOG_HEAP2_MULTI_INSERT {
            reject_vm_blocks(decoded, "XLOG_HEAP2_MULTI_INSERT")?;
            let xlrec = v19::XlHeapMultiInsert::decode(buf);

            let offset_array_len = if decoded.xl_info & pg_constants::XLOG_HEAP_INIT_PAGE > 0 {
                // the offsets array is omitted if XLOG_HEAP_INIT_PAGE is set
                0
            } else {
                size_of::<u16>() * xlrec.ntuples as usize
            };
            assert_eq!(offset_array_len, buf.remaining());

            if (xlrec.flags & pg_constants::XLH_INSERT_ALL_VISIBLE_CLEARED) != 0 {
                new_heap_blkno = Some(heap_blkno(decoded, b19::HEAP_MULTI_INSERT_BLKREF_HEAP)?);
            }
        } else if info == pg_constants::XLOG_HEAP2_LOCK_UPDATED {
            // Emitted by Neon computes. As in 17 and 18 it registers only the
            // heap page, as block 0, on the fork.
            reject_vm_blocks(decoded, "XLOG_HEAP2_LOCK_UPDATED")?;
            let xlrec = v19::XlHeapLockUpdated::decode(buf);
            if (xlrec.flags & pg_constants::XLH_LOCK_ALL_FROZEN_CLEARED) != 0 {
                old_heap_blkno = Some(heap_blkno(decoded, 0)?);
                flags = pg_constants::VISIBILITYMAP_ALL_FROZEN;
            }
        } else {
            // XLOG_HEAP2_REWRITE, XLOG_HEAP2_NEW_CID. There is no
            // XLOG_HEAP2_VISIBLE in 19.
            reject_vm_blocks(decoded, "RM_HEAP2")?;
        }
    } else {
        anyhow::bail!("Unknown RMGR {} for Heap decoding", decoded.xl_rmid);
    }

    Ok((new_heap_blkno, old_heap_blkno, flags))
}

/// Postgres 19 prune records (XLOG_HEAP2_PRUNE_ON_ACCESS, _VACUUM_SCAN and
/// _VACUUM_CLEANUP) set VM bits: log_heap_prune_and_freeze() registers the VM
/// page as block 1 and sets XLHP_VM_ALL_VISIBLE (and XLHP_VM_ALL_FROZEN) in
/// `xl_heap_prune.flags`. COPY FREEZE on our fork logs its VM bits the same
/// way, as PRUNE_VACUUM_SCAN with no items.
///
/// Under owner decision D1-A the record is stored for the VM page too and
/// walredo replays it there. So a VM block is accepted only in that form:
/// as block id 1, with XLHP_VM_ALL_VISIBLE set, and for the same relation as
/// heap block 0. A VM flag without the VM block is refused as well, since
/// upstream always registers the two together.
fn check_prune_vm_block(decoded: &DecodedWALRecord, xlrec_flags: u16) -> anyhow::Result<()> {
    use postgres_ffi::v19::bindings as b19;

    let what = |problem: String| {
        anyhow::anyhow!(
            "XLOG_HEAP2_PRUNE record (rmgr {}, info {:#04x}, flags {:#06x}) {problem}; \
             only a VM block as block id {} with XLHP_VM_ALL_VISIBLE set, for the \
             relation of heap block 0, is supported",
            decoded.xl_rmid,
            decoded.xl_info,
            xlrec_flags,
            b19::HEAP_PRUNE_BLKREF_VM,
        )
    };

    let vm_flags = xlrec_flags & (b19::XLHP_VM_ALL_VISIBLE | b19::XLHP_VM_ALL_FROZEN);
    let mut vm_blocks = decoded
        .blocks
        .iter()
        .filter(|blk| blk.forknum == VISIBILITYMAP_FORKNUM);
    let Some(vm_blk) = vm_blocks.next() else {
        if vm_flags != 0 {
            return Err(what("sets VM bits without a VM block".to_string()));
        }
        return Ok(());
    };
    if let Some(extra) = vm_blocks.next() {
        return Err(what(format!(
            "registers a second visibility map block {} as block id {}",
            extra.blkno, extra.block_id
        )));
    }
    if vm_blk.block_id != b19::HEAP_PRUNE_BLKREF_VM {
        return Err(what(format!(
            "registers visibility map block {} as block id {}",
            vm_blk.blkno, vm_blk.block_id
        )));
    }
    if xlrec_flags & b19::XLHP_VM_ALL_VISIBLE == 0 {
        return Err(what(format!(
            "registers visibility map block {} without XLHP_VM_ALL_VISIBLE",
            vm_blk.blkno
        )));
    }
    let heap_blk = decoded
        .blocks
        .iter()
        .find(|blk| blk.block_id == 0 && blk.forknum == MAIN_FORKNUM)
        .ok_or_else(|| what("has no heap block with block id 0".to_string()))?;
    let same_rel = (
        heap_blk.rnode_spcnode,
        heap_blk.rnode_dbnode,
        heap_blk.rnode_relnode,
    ) == (
        vm_blk.rnode_spcnode,
        vm_blk.rnode_dbnode,
        vm_blk.rnode_relnode,
    );
    if !same_rel {
        return Err(what(format!(
            "registers visibility map block {} of relation {}/{}/{}, not of the heap \
             block's relation {}/{}/{}",
            vm_blk.blkno,
            vm_blk.rnode_spcnode,
            vm_blk.rnode_dbnode,
            vm_blk.rnode_relnode,
            heap_blk.rnode_spcnode,
            heap_blk.rnode_dbnode,
            heap_blk.rnode_relnode
        )));
    }
    Ok(())
}

/// Fails unless the main data of an xlog record is exactly `len` bytes.
fn check_xlog_data_len(
    what: &str,
    decoded: &DecodedWALRecord,
    buf: &Bytes,
    len: usize,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        buf.remaining() == len,
        "{what} record (info {:#04x}) has {} bytes of main data, expected {len}",
        decoded.xl_info,
        buf.remaining()
    );
    Ok(())
}

/// The block number of the main-fork block registered with `block_id`.
fn heap_blkno(decoded: &DecodedWALRecord, block_id: u8) -> anyhow::Result<u32> {
    decoded
        .blocks
        .iter()
        .find(|blk| blk.block_id == block_id && blk.forknum == MAIN_FORKNUM)
        .map(|blk| blk.blkno)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "heap record (rmgr {}, info {:#04x}) has no heap block with block id {block_id}",
                decoded.xl_rmid,
                decoded.xl_info
            )
        })
}

#[cfg(test)]
mod tests;
