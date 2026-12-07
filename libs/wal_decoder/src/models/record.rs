//! This module defines the WAL record format used within the pageserver.

use bytes::Bytes;
use postgres_ffi::walrecord::{MultiXactMember, describe_postgres_wal_record};
use postgres_ffi::{MultiXactId, MultiXactOffset, TransactionId};
use postgres_ffi_types::TimestampTz;
use serde::{Deserialize, Serialize};
use utils::bin_ser::DeserializeError;

/// Each update to a page is represented by a NeonWalRecord. It can be a wrapper
/// around a PostgreSQL WAL record, or a custom neon-specific "record".
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum NeonWalRecord {
    /// Native PostgreSQL WAL record
    Postgres { will_init: bool, rec: Bytes },

    /// Clear bits in heap visibility map. ('flags' is bitmap of bits to clear)
    ClearVisibilityMapFlags {
        new_heap_blkno: Option<u32>,
        old_heap_blkno: Option<u32>,
        flags: u8,
    },
    /// Mark transaction IDs as committed on a CLOG page
    ClogSetCommitted {
        xids: Vec<TransactionId>,
        timestamp: TimestampTz,
    },
    /// Mark transaction IDs as aborted on a CLOG page
    ClogSetAborted { xids: Vec<TransactionId> },
    /// Extend multixact offsets SLRU
    MultixactOffsetCreate {
        mid: MultiXactId,
        moff: MultiXactOffset,
    },
    /// Extend multixact members SLRU.
    MultixactMembersCreate {
        moff: MultiXactOffset,
        members: Vec<MultiXactMember>,
    },
    /// Update the map of AUX files, either writing or dropping an entry
    AuxFile {
        file_path: String,
        content: Option<Bytes>,
    },
    // Truncate visibility map page
    TruncateVisibilityMap {
        trunc_byte: usize,
        trunc_offs: usize,
    },

    // The two multixact records for Postgres 19 and later, where a MultiXactOffset is 64 bits
    // wide, so an offsets page holds 1024 of them (2048 before) and these records carry
    // the offset as 64 bits. Separate variants, placed here and not widened above, because
    // the records are persisted in layer files and the variants above keep their encoding;
    // keep them before the testing-only variant.
    /// Extend multixact offsets SLRU (Postgres 19 and later)
    MultixactOffsetCreate64 { mid: MultiXactId, moff: u64 },
    /// Extend multixact members SLRU (Postgres 19 and later)
    MultixactMembersCreate64 {
        moff: u64,
        members: Vec<MultiXactMember>,
    },

    /// A testing record for unit testing purposes. It supports append data to an existing image, or clear it.
    #[cfg(feature = "testing")]
    Test {
        /// Append a string to the image.
        append: String,
        /// Clear the image before appending.
        clear: bool,
        /// Treat this record as an init record. `clear` should be set to true if this field is set
        /// to true. This record does not need the history WALs to reconstruct. See [`NeonWalRecord::will_init`] and
        /// its references in `timeline.rs`.
        will_init: bool,
        /// Only append the record if the current image is the same as the one specified in this field.
        only_if: Option<String>,
    },
}

impl NeonWalRecord {
    /// Does replaying this WAL record initialize the page from scratch, or does
    /// it need to be applied over the previous image of the page?
    pub fn will_init(&self) -> bool {
        // If you change this function, you'll also need to change ValueBytes::will_init
        match self {
            NeonWalRecord::Postgres { will_init, rec: _ } => *will_init,
            #[cfg(feature = "testing")]
            NeonWalRecord::Test { will_init, .. } => *will_init,
            // None of the special neon record types currently initialize the page
            _ => false,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_append(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: false,
            will_init: false,
            only_if: None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_append_conditional(s: impl AsRef<str>, only_if: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: false,
            will_init: false,
            only_if: Some(only_if.as_ref().to_string()),
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_clear(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: true,
            will_init: false,
            only_if: None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_init(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: true,
            will_init: true,
            only_if: None,
        }
    }
}

/// Build a human-readable string to describe a WAL record
///
/// For debugging purposes
pub fn describe_wal_record(rec: &NeonWalRecord) -> Result<String, DeserializeError> {
    match rec {
        NeonWalRecord::Postgres { will_init, rec } => Ok(format!(
            "will_init: {}, {}",
            will_init,
            describe_postgres_wal_record(rec)?
        )),
        _ => Ok(format!("{rec:?}")),
    }
}

/// Review Focus 2: the encoding of `NeonWalRecord` is persisted in layer files and sent
/// from safekeepers to pageservers, so it must not change.
#[cfg(test)]
mod golden_tests {
    use bytes::Bytes;
    use postgres_ffi::walrecord::MultiXactMember;
    use utils::bin_ser::BeSer;

    use super::NeonWalRecord;
    use crate::models::value::Value;

    /// One sample of every variant that exists without the `testing` feature on branch
    /// pg18-pg19 (299736258), with the bytes it serializes to there. Captured by running
    /// this same sample list on a detached worktree of 299736258.
    fn pg18_pg19_samples() -> Vec<(NeonWalRecord, &'static str)> {
        vec![
            (
                NeonWalRecord::Postgres {
                    will_init: true,
                    rec: Bytes::from_static(b"\x01\x02\x03"),
                },
                "00000000010000000000000003010203",
            ),
            (
                NeonWalRecord::ClearVisibilityMapFlags {
                    new_heap_blkno: Some(7),
                    old_heap_blkno: None,
                    flags: 3,
                },
                "0000000101000000070003",
            ),
            (
                NeonWalRecord::ClogSetCommitted {
                    xids: vec![100, 101],
                    timestamp: 0x0102_0304_0506_0708,
                },
                "00000002000000000000000200000064000000650102030405060708",
            ),
            (
                NeonWalRecord::ClogSetAborted { xids: vec![200] },
                "000000030000000000000001000000c8",
            ),
            (
                NeonWalRecord::MultixactOffsetCreate {
                    mid: 0x1122_3344,
                    moff: 0x5566_7788,
                },
                "000000041122334455667788",
            ),
            (
                NeonWalRecord::MultixactMembersCreate {
                    moff: 0xAABB_CCDD,
                    members: members(),
                },
                "00000005aabbccdd0000000000000002000003e800000002000003e900000005",
            ),
            (
                NeonWalRecord::AuxFile {
                    file_path: "pg_logical/mappings/x".to_string(),
                    content: Some(Bytes::from_static(b"ab")),
                },
                "00000006000000000000001570675f6c6f676963616c2f6d617070696e67732f78\
                 0100000000000000026162",
            ),
            (
                NeonWalRecord::AuxFile {
                    file_path: "y".to_string(),
                    content: None,
                },
                "0000000600000000000000017900",
            ),
            (
                NeonWalRecord::TruncateVisibilityMap {
                    trunc_byte: 5,
                    trunc_offs: 3,
                },
                "0000000700000000000000050000000000000003",
            ),
        ]
    }

    fn members() -> Vec<MultiXactMember> {
        vec![
            MultiXactMember {
                xid: 1000,
                status: 2,
            },
            MultiXactMember {
                xid: 1001,
                status: 5,
            },
        ]
    }

    /// The variants added for Postgres 19 (D2-A), with the indices and field order of
    /// Peat's definition at 60cd2acc: 8 and 9, right after TruncateVisibilityMap, in
    /// every build. `mid` is a u32 and `moff` a u64, big-endian like everything here.
    fn v19_samples() -> Vec<(NeonWalRecord, &'static str)> {
        vec![
            (
                NeonWalRecord::MultixactOffsetCreate64 {
                    mid: 0x1122_3344,
                    moff: 0x1_0000_0400,
                },
                "00000008112233440000000100000400",
            ),
            (
                NeonWalRecord::MultixactMembersCreate64 {
                    moff: 0x1_0000_0400,
                    members: members(),
                },
                "000000090000000100000400\
                 0000000000000002000003e800000002000003e900000005",
            ),
        ]
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn check(samples: Vec<(NeonWalRecord, &'static str)>) {
        for (rec, expected) in samples {
            let bytes = rec.ser().unwrap();
            assert_eq!(hex(&bytes), expected, "{rec:?}");
            assert_eq!(NeonWalRecord::des(&bytes).unwrap(), rec);
            // As a layer file stores it: Value::WalRecord is variant 1
            let value = Value::WalRecord(rec.clone()).ser().unwrap();
            assert_eq!(hex(&value), format!("00000001{expected}"), "{rec:?}");
        }
    }

    #[test]
    fn neon_wal_record_golden_bytes() {
        check(pg18_pg19_samples());
    }

    #[test]
    fn neon_wal_record_v19_variants_golden_bytes() {
        check(v19_samples());
    }

    /// Ruling on the D2-A gate: Peat places the two 19 variants before the testing-only
    /// `Test` variant, so in builds with the `testing` feature `Test` moves from index 8
    /// (on pg18-pg19, bytes 00000008…) to 10. Without `testing` it does not exist, and
    /// every other variant keeps its index. `Test` records never leave the test binary
    /// that wrote them.
    #[cfg(feature = "testing")]
    #[test]
    fn neon_wal_record_test_variant_moved_to_index_10() {
        check(vec![(
            NeonWalRecord::Test {
                append: "a".to_string(),
                clear: true,
                will_init: false,
                only_if: Some("b".to_string()),
            },
            "0000000a000000000000000161010001000000000000000162",
        )]);
    }
}
