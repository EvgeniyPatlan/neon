//!
//! Multixact SLRU layout that depends on the Postgres major version.
//!
//! A MultiXactOffset is 32 bits wide up to Postgres 18 and 64 bits wide since 19
//! (multixact_internal.h), so a page of pg_multixact/offsets holds BLCKSZ/4 = 2048
//! entries up to 18 and BLCKSZ/8 = 1024 since 19. The members pages are laid out
//! the same in every version, but since 19 the members segments are numbered with
//! 64 bits and named with fifteen hex digits (`long_segment_names`), where every
//! other segment, and every segment of an earlier version, has four.
//!
//! The offsets helpers take the multixact id as `u64`, like 19's
//! MultiXactIdToOffsetPage() returns an int64, so that callers holding a widened
//! value don't need to narrow it first.
//!
use crate::PgMajorVersion;
use crate::pg_constants;

/// Size in bytes of one entry of pg_multixact/offsets: 4 up to Postgres 18, 8 since 19.
pub const fn mx_offset_entry_size(pg_version: PgMajorVersion) -> usize {
    if pg_version.major_version_num() >= 19 {
        8
    } else {
        4
    }
}

/// The page of pg_multixact/offsets that holds the entry of multixact `multi`
/// (MultiXactIdToOffsetPage()).
pub fn mx_offset_to_page(pg_version: PgMajorVersion, multi: u64) -> u32 {
    (multi / pg_constants::multixact_offsets_per_page(pg_version) as u64) as u32
}

/// The index, within its page, of the pg_multixact/offsets entry of multixact `multi`
/// (MultiXactIdToOffsetEntry()). Multiply by [`mx_offset_entry_size`] for the byte offset.
pub fn mx_offset_to_entry(pg_version: PgMajorVersion, multi: u64) -> u32 {
    (multi % pg_constants::multixact_offsets_per_page(pg_version) as u64) as u32
}

/// The file name, within pg_multixact/members, of members segment `segno`.
pub fn members_segment_name(pg_version: PgMajorVersion, segno: u32) -> String {
    if pg_version >= PgMajorVersion::PG19 {
        format!("{segno:015X}")
    } else {
        format!("{segno:04X}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn members_segment_name_has_15_hex_digits_since_19() {
        assert_eq!(
            members_segment_name(PgMajorVersion::PG19, 1),
            "000000000000001"
        );
        assert_eq!(members_segment_name(PgMajorVersion::PG19, 1).len(), 15);
        assert_eq!(
            members_segment_name(PgMajorVersion::PG19, 0x14078),
            "000000000014078"
        );
        assert_eq!(members_segment_name(PgMajorVersion::PG18, 1), "0001");
        assert_eq!(members_segment_name(PgMajorVersion::PG14, 0xABCD), "ABCD");
        // %04X is a minimum width, as in SlruFileName()
        assert_eq!(members_segment_name(PgMajorVersion::PG18, 0x14078), "14078");
    }

    #[test]
    fn offsets_page_and_entry_follow_the_entry_width() {
        for pg in [
            PgMajorVersion::PG14,
            PgMajorVersion::PG15,
            PgMajorVersion::PG16,
            PgMajorVersion::PG17,
            PgMajorVersion::PG18,
        ] {
            assert_eq!(mx_offset_entry_size(pg), 4);
            assert_eq!(pg_constants::multixact_offsets_per_page(pg), 2048);
            assert_eq!(mx_offset_to_page(pg, 2047), 0);
            assert_eq!(mx_offset_to_entry(pg, 2047), 2047);
            assert_eq!(mx_offset_to_page(pg, 2048), 1);
            assert_eq!(mx_offset_to_entry(pg, 2048), 0);
            assert_eq!(mx_offset_to_page(pg, u32::MAX as u64), 2_097_151);
            assert_eq!(mx_offset_to_entry(pg, u32::MAX as u64), 2047);
        }
        let pg = PgMajorVersion::PG19;
        assert_eq!(mx_offset_entry_size(pg), 8);
        assert_eq!(pg_constants::multixact_offsets_per_page(pg), 1024);
        assert_eq!(mx_offset_to_page(pg, 1023), 0);
        assert_eq!(mx_offset_to_entry(pg, 1023), 1023);
        assert_eq!(mx_offset_to_page(pg, 1025), 1);
        assert_eq!(mx_offset_to_entry(pg, 1025), 1);
        assert_eq!(mx_offset_to_page(pg, 2048), 2);
        assert_eq!(mx_offset_to_page(pg, u32::MAX as u64), 4_194_303);
        assert_eq!(mx_offset_to_entry(pg, u32::MAX as u64), 1023);
        // One page per BLCKSZ of entries
        assert_eq!(
            pg_constants::multixact_offsets_per_page(pg) as usize * mx_offset_entry_size(pg),
            crate::BLCKSZ as usize
        );
    }
}
