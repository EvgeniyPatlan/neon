//! Tests for postgres_ffi xlog_utils module. Put it here to break cyclic dependency.

use super::*;
use crate::{error, info};
use regex::Regex;
use std::cmp::min;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::Write;
use std::{env, str::FromStr};
use utils::const_assert;
use utils::lsn::Lsn;

fn init_logging() {
    let _ = env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(format!(
        "crate=info,postgres_ffi::{PG_MAJORVERSION}::xlog_utils=trace"
    )))
    .is_test(true)
    .try_init();
}

/// Test that find_end_of_wal returns the same results as pg_dump on various
/// WALs created by Crafter.
fn test_end_of_wal<C: crate::Crafter>(test_name: &str) {
    use crate::*;

    let pg_version = MY_PGVERSION;

    // Craft some WAL
    let top_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..");
    let cfg = Conf {
        pg_version,
        pg_distrib_dir: top_path.join("pg_install"),
        datadir: top_path.join(format!("test_output/{test_name}-{PG_MAJORVERSION}")),
    };
    if cfg.datadir.exists() {
        fs::remove_dir_all(&cfg.datadir).unwrap();
    }
    cfg.initdb().unwrap();
    let srv = cfg.start_server().unwrap();
    let intermediate_lsns = C::craft(&mut srv.connect_with_timeout().unwrap()).unwrap();
    let intermediate_lsns: Vec<Lsn> = intermediate_lsns
        .iter()
        .map(|&lsn| u64::from(lsn).into())
        .collect();
    // Kill postgres. Note that it might have inserted to WAL something after
    // 'craft' did its job.
    srv.kill();

    // Check find_end_of_wal on the initial WAL
    let last_segment = cfg
        .wal_dir()
        .read_dir()
        .unwrap()
        .map(|f| f.unwrap().file_name())
        .filter(|fname| IsXLogFileName(fname))
        .max()
        .unwrap();
    let expected_end_of_wal = find_pg_waldump_end_of_wal(&cfg, &last_segment);
    for start_lsn in intermediate_lsns
        .iter()
        .chain(std::iter::once(&expected_end_of_wal))
    {
        // Erase all WAL before `start_lsn` to ensure it's not used by `find_end_of_wal`.
        // We assume that `start_lsn` is non-decreasing.
        info!(
            "Checking with start_lsn={}, erasing WAL before it",
            start_lsn
        );
        for file in fs::read_dir(cfg.wal_dir()).unwrap().flatten() {
            let fname = file.file_name();
            if !IsXLogFileName(&fname) {
                continue;
            }
            let (segno, _) = XLogFromFileName(&fname, WAL_SEGMENT_SIZE).unwrap();
            let seg_start_lsn = XLogSegNoOffsetToRecPtr(segno, 0, WAL_SEGMENT_SIZE);
            if seg_start_lsn > u64::from(*start_lsn) {
                continue;
            }
            let mut f = File::options().write(true).open(file.path()).unwrap();
            static ZEROS: [u8; WAL_SEGMENT_SIZE] = [0u8; WAL_SEGMENT_SIZE];
            f.write_all(
                &ZEROS[0..min(
                    WAL_SEGMENT_SIZE,
                    (u64::from(*start_lsn) - seg_start_lsn) as usize,
                )],
            )
            .unwrap();
        }
        check_end_of_wal(&cfg, &last_segment, *start_lsn, expected_end_of_wal);
    }
}

fn find_pg_waldump_end_of_wal(cfg: &crate::Conf, last_segment: &OsStr) -> Lsn {
    // Get the actual end of WAL by pg_waldump
    let waldump_output = cfg
        .pg_waldump(OsStr::new("000000010000000000000001"), last_segment)
        .unwrap()
        .stderr;
    let waldump_output = std::str::from_utf8(&waldump_output).unwrap();
    let caps = match Regex::new(r"invalid record length at (.+):")
        .unwrap()
        .captures(waldump_output)
    {
        Some(caps) => caps,
        None => {
            error!("Unable to parse pg_waldump's stderr:\n{}", waldump_output);
            panic!();
        }
    };
    let waldump_wal_end = Lsn::from_str(caps.get(1).unwrap().as_str()).unwrap();
    info!("waldump erred on {}", waldump_wal_end);
    waldump_wal_end
}

fn check_end_of_wal(
    cfg: &crate::Conf,
    last_segment: &OsStr,
    start_lsn: Lsn,
    expected_end_of_wal: Lsn,
) {
    // Check end_of_wal on non-partial WAL segment (we treat it as fully populated)
    // let wal_end = find_end_of_wal(&cfg.wal_dir(), WAL_SEGMENT_SIZE, start_lsn).unwrap();
    // info!(
    //     "find_end_of_wal returned wal_end={} with non-partial WAL segment",
    //     wal_end
    // );
    // assert_eq!(wal_end, expected_end_of_wal_non_partial);

    // Rename file to partial to actually find last valid lsn, then rename it back.
    fs::rename(
        cfg.wal_dir().join(last_segment),
        cfg.wal_dir()
            .join(format!("{}.partial", last_segment.to_str().unwrap())),
    )
    .unwrap();
    let wal_end = find_end_of_wal(&cfg.wal_dir(), WAL_SEGMENT_SIZE, start_lsn).unwrap();
    info!(
        "find_end_of_wal returned wal_end={} with partial WAL segment",
        wal_end
    );
    assert_eq!(wal_end, expected_end_of_wal);
    fs::rename(
        cfg.wal_dir()
            .join(format!("{}.partial", last_segment.to_str().unwrap())),
        cfg.wal_dir().join(last_segment),
    )
    .unwrap();
}

const_assert!(WAL_SEGMENT_SIZE == 16 * 1024 * 1024);

#[test]
pub fn test_find_end_of_wal_simple() {
    init_logging();
    test_end_of_wal::<crate::Simple>("test_find_end_of_wal_simple");
}

#[test]
pub fn test_find_end_of_wal_crossing_segment_followed_by_small_one() {
    init_logging();
    test_end_of_wal::<crate::WalRecordCrossingSegmentFollowedBySmallOne>(
        "test_find_end_of_wal_crossing_segment_followed_by_small_one",
    );
}

#[test]
pub fn test_find_end_of_wal_last_crossing_segment() {
    init_logging();
    test_end_of_wal::<crate::LastWalRecordCrossingSegment>(
        "test_find_end_of_wal_last_crossing_segment",
    );
}

/// Check the math in update_next_xid
///
/// NOTE: These checks are sensitive to the value of XID_CHECKPOINT_INTERVAL,
/// currently 1024.
#[test]
pub fn test_update_next_xid() {
    let checkpoint_buf = [0u8; size_of::<CheckPoint>()];
    let mut checkpoint = CheckPoint::decode(&checkpoint_buf).unwrap();

    checkpoint.nextXid = FullTransactionId { value: 10 };
    assert_eq!(checkpoint.nextXid.value, 10);

    // The input XID gets rounded up to the next XID_CHECKPOINT_INTERVAL
    // boundary
    checkpoint.update_next_xid(100);
    assert_eq!(checkpoint.nextXid.value, 1024);

    // No change
    checkpoint.update_next_xid(500);
    assert_eq!(checkpoint.nextXid.value, 1024);
    checkpoint.update_next_xid(1023);
    assert_eq!(checkpoint.nextXid.value, 1024);

    // The function returns the *next* XID, given the highest XID seen so
    // far. So when we pass 1024, the nextXid gets bumped up to the next
    // XID_CHECKPOINT_INTERVAL boundary.
    checkpoint.update_next_xid(1024);
    assert_eq!(checkpoint.nextXid.value, 2048);
}

#[test]
pub fn test_update_next_multixid() {
    let checkpoint_buf = [0u8; size_of::<CheckPoint>()];
    let mut checkpoint = CheckPoint::decode(&checkpoint_buf).unwrap();

    // simple case
    checkpoint.nextMulti = 20;
    checkpoint.nextMultiOffset = 20;
    checkpoint.update_next_multixid(1000, 2000);
    assert_eq!(checkpoint.nextMulti, 1000);
    assert_eq!(checkpoint.nextMultiOffset, 2000);

    // No change
    checkpoint.update_next_multixid(500, 900);
    assert_eq!(checkpoint.nextMulti, 1000);
    assert_eq!(checkpoint.nextMultiOffset, 2000);

    // Close to wraparound, but not wrapped around yet
    checkpoint.nextMulti = 0xffff0000;
    checkpoint.nextMultiOffset = 0xfffe0000;
    checkpoint.update_next_multixid(0xffff00ff, 0xfffe00ff);
    assert_eq!(checkpoint.nextMulti, 0xffff00ff);
    assert_eq!(checkpoint.nextMultiOffset, 0xfffe00ff);

    // MultiXactOffset is 32 bits wide up to PostgreSQL 18, and wraps around; since 19 it is
    // 64 bits wide and does not.
    let offset_wraps = MultiXactOffset::BITS == 32;

    // Wraparound
    checkpoint.update_next_multixid(1, 900);
    assert_eq!(checkpoint.nextMulti, 1);
    assert_eq!(checkpoint.nextMultiOffset, if offset_wraps { 900 } else { 0xfffe00ff });

    // Wraparound nextMulti to 0.
    //
    // It's a bit surprising that nextMulti can be 0, because that's a special value
    // (InvalidMultiXactId). However, that's how Postgres does it at multi-xid wraparound:
    // nextMulti wraps around to 0, but then when the next multi-xid is assigned, it skips
    // the 0 and the next multi-xid actually assigned is 1.
    checkpoint.nextMulti = 0xffff0000;
    checkpoint.nextMultiOffset = 0xfffe0000;
    checkpoint.update_next_multixid(0, 0xfffe00ff);
    assert_eq!(checkpoint.nextMulti, 0);
    assert_eq!(checkpoint.nextMultiOffset, 0xfffe00ff);

    // Wraparound nextMultiOffset to 0
    checkpoint.update_next_multixid(0, 0);
    assert_eq!(checkpoint.nextMulti, 0);
    assert_eq!(checkpoint.nextMultiOffset, if offset_wraps { 0 } else { 0xfffe00ff });
}

#[test]
pub fn test_encode_logical_message() {
    let expected = [
        64, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 21, 0, 0, 170, 34, 166, 227, 255, 38,
        0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 112, 114, 101, 102,
        105, 120, 0, 109, 101, 115, 115, 97, 103, 101,
    ];
    let actual = encode_logical_message("prefix", "message");
    assert_eq!(expected, actual[..]);
}

/// PG_CONTROL_VERSION and CATALOG_VERSION_NO of the vendored Postgres of this
/// major, as defined in catalog/pg_control.h and catalog/catversion.h.
fn expected_control_and_catalog_version() -> (u32, u32) {
    use postgres_ffi::PgMajorVersion;
    match MY_PGVERSION {
        PgMajorVersion::PG14 => (1300, 202107181),
        PgMajorVersion::PG15 => (1300, 202209061),
        PgMajorVersion::PG16 => (1300, 202307071),
        PgMajorVersion::PG17 => (1700, 202406281),
        // REL_18_7: PG_CONTROL_VERSION 1800, CATALOG_VERSION_NO 202506291
        PgMajorVersion::PG18 => (1800, 202506291),
        // REL_19_STABLE_neon (19.0): PG_CONTROL_VERSION 1905, CATALOG_VERSION_NO 202610061
        PgMajorVersion::PG19 => (1905, 202610061),
    }
}

fn wal_test_conf(test_name: &str) -> crate::Conf {
    let top_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..");
    let cfg = crate::Conf {
        pg_version: MY_PGVERSION,
        pg_distrib_dir: top_path.join("pg_install"),
        datadir: top_path.join(format!("test_output/{test_name}-{PG_MAJORVERSION}")),
    };
    if cfg.datadir.exists() {
        fs::remove_dir_all(&cfg.datadir).unwrap();
    }
    cfg
}

/// Reads the WAL of `cfg` from `lsn` up to the end of the last segment file.
fn read_wal_from(cfg: &crate::Conf, lsn: Lsn) -> Vec<u8> {
    let mut wal = Vec::new();
    let mut segno = lsn.segment_number(WAL_SEGMENT_SIZE);
    let mut offset = lsn.segment_offset(WAL_SEGMENT_SIZE);
    loop {
        let path = cfg.wal_dir().join(XLogFileName(1, segno, WAL_SEGMENT_SIZE));
        if !path.exists() {
            break;
        }
        wal.extend_from_slice(&fs::read(path).unwrap()[offset..]);
        segno += 1;
        offset = 0;
    }
    assert!(!wal.is_empty(), "no WAL found at {lsn}");
    wal
}

/// Decodes the WAL records of `cfg` that start at `lsn`, until `pred` accepts one.
fn find_wal_record(
    cfg: &crate::Conf,
    lsn: Lsn,
    pred: impl Fn(&postgres_ffi::walrecord::DecodedWALRecord) -> bool,
) -> postgres_ffi::walrecord::DecodedWALRecord {
    use postgres_ffi::walrecord::{DecodedWALRecord, decode_wal_record};
    let mut decoder = postgres_ffi::waldecoder::WalStreamDecoder::new(lsn, MY_PGVERSION);
    decoder.feed_bytes(&read_wal_from(cfg, lsn));
    while let Some((end_lsn, record)) = decoder.poll_decode().unwrap() {
        let mut decoded = DecodedWALRecord::default();
        decode_wal_record(record, &mut decoded, MY_PGVERSION).unwrap();
        if pred(&decoded) {
            return decoded;
        }
        info!("skipping record ending at {end_lsn}");
    }
    panic!("no matching WAL record after {lsn}");
}

/// Decodes the control file and the shutdown checkpoint record written by
/// this major's initdb, and checks both against the C headers' values.
#[test]
pub fn test_decode_control_file_and_checkpoint_record() {
    init_logging();
    let cfg = wal_test_conf("test_decode_control_file_and_checkpoint_record");
    cfg.initdb().unwrap();

    let control_bytes = fs::read(cfg.datadir.join("global/pg_control")).unwrap();
    let control = ControlFileData::decode(&control_bytes).unwrap();
    let (control_version, catalog_version) = expected_control_and_catalog_version();
    assert_eq!(control.pg_control_version, control_version);
    assert_eq!(control.catalog_version_no, catalog_version);
    assert_eq!(control.state, DBState_DB_SHUTDOWNED);
    // initdb runs without data checksums on every version, also on 18 and 19 where they are
    // on by default: Neon does not maintain page checksums.
    assert_eq!(control.data_checksum_version, 0);
    // encode() recomputes the CRC: a decoded file round-trips byte for byte
    let control_size = size_of::<ControlFileData>();
    assert_eq!(
        control.encode()[..control_size],
        control_bytes[..control_size]
    );

    let checkpoint_lsn = Lsn(control.checkPoint);
    let decoded = find_wal_record(&cfg, checkpoint_lsn, |_| true);
    assert_eq!(decoded.xl_rmid, postgres_ffi::pg_constants::RM_XLOG_ID);
    assert_eq!(
        decoded.xl_info & postgres_ffi::pg_constants::XLR_RMGR_INFO_MASK,
        postgres_ffi::pg_constants::XLOG_CHECKPOINT_SHUTDOWN
    );
    let main_data = &decoded.record[decoded.main_data_offset..];
    assert_eq!(main_data.len(), size_of::<CheckPoint>());
    let checkpoint = CheckPoint::decode(main_data).unwrap();
    assert_eq!(
        checkpoint.encode().unwrap(),
        control.checkPointCopy.encode().unwrap()
    );
    assert_eq!(checkpoint.redo, control.checkPoint);
    assert_eq!(checkpoint.ThisTimeLineID, 1);
}

/// Commits a DROP TABLE with a replication origin set, on a real server of
/// this major, and decodes the commit record. The origin LSN is the last
/// field of the record, after the dropped stats items (PG15+, whose size
/// changed in PG18) and the invalidation messages, so it only comes out
/// right if everything before it was parsed with the right sizes.
#[test]
pub fn test_decode_xact_commit_with_origin() {
    use postgres_ffi::pg_constants;
    use postgres_ffi::walrecord::XlXactParsedRecord;

    init_logging();
    let cfg = wal_test_conf("test_decode_xact_commit_with_origin");
    cfg.initdb().unwrap();
    // No neon library here: this test only needs core Postgres.
    let srv = cfg.start_server_with_config(&[]).unwrap();
    let mut client = srv.connect_with_timeout().unwrap();
    client
        .batch_execute(
            "CREATE TABLE t5_dropped(x int);
             INSERT INTO t5_dropped VALUES (1);
             SELECT pg_replication_origin_create('t5_origin');
             SELECT pg_replication_origin_session_setup('t5_origin');",
        )
        .unwrap();
    let start_lsn: postgres::types::PgLsn = client
        .query_one("SELECT pg_current_wal_insert_lsn()", &[])
        .unwrap()
        .get(0);
    client
        .batch_execute(
            "BEGIN;
             SELECT pg_replication_origin_xact_setup('0/12345678', now());
             DROP TABLE t5_dropped;
             COMMIT;",
        )
        .unwrap();
    drop(client);
    srv.kill();

    let decoded = find_wal_record(&cfg, Lsn(u64::from(start_lsn)), |d| {
        d.xl_rmid == pg_constants::RM_XACT_ID
            && d.xl_info & pg_constants::XLOG_XACT_OPMASK == pg_constants::XLOG_XACT_COMMIT
    });
    let mut buf = decoded.record.slice(decoded.main_data_offset..);
    let parsed =
        XlXactParsedRecord::decode(&mut buf, decoded.xl_xid, decoded.xl_info, MY_PGVERSION);
    assert_eq!(parsed.xnodes.len(), 1, "the dropped table's relfilenode");
    assert_ne!(parsed.xinfo & pg_constants::XACT_XINFO_HAS_ORIGIN, 0);
    if MY_PGVERSION >= postgres_ffi::PgMajorVersion::PG15 {
        assert_ne!(
            parsed.xinfo & postgres_ffi::v15::bindings::XACT_XINFO_HAS_DROPPED_STATS,
            0
        );
    }
    assert_eq!(parsed.origin_lsn, Lsn(0x12345678));
    // Only xl_xact_origin.origin_timestamp is left: the parser skips it.
    assert_eq!(buf.len(), 8, "commit record parsed up to origin_timestamp");
}

/// Page headers in the WAL that Neon generates itself (generate_wal_segment for a basebackup,
/// and the WalGenerator of the safekeeper tests) never set 0x0004 on 19: there it is
/// XLP_FIRST_IS_OVERWRITE_CONTRECORD, and XLP_BKP_REMOVABLE is gone. Up to 18 the
/// WalGenerator sets XLP_BKP_REMOVABLE (0x0004), as Postgres does.
#[test]
pub fn test_generated_wal_page_headers() {
    use postgres_ffi::pg_constants::{XLP_FIRST_IS_CONTRECORD, XLP_LONG_HEADER};
    use postgres_ffi::{PgMajorVersion, XLOG_BLCKSZ};

    const BIT_0X0004: u16 = 0x0004;
    fn xlp_info(page: &[u8]) -> u16 {
        u16::from_le_bytes([page[2], page[3]])
    }

    // generate_wal_segment: the first page and the page holding a mid-segment LSN
    let seg_start = WAL_SEGMENT_SIZE as u64;
    let lsn = Lsn(seg_start + 3 * XLOG_BLCKSZ as u64 + 40);
    let seg = generate_wal_segment(1, 42, lsn).unwrap();
    let first = xlp_info(&seg[..]);
    assert_eq!(first, XLP_LONG_HEADER);
    let mid = xlp_info(&seg[3 * XLOG_BLCKSZ..]);
    assert_eq!(mid, XLP_FIRST_IS_CONTRECORD);

    // WalGenerator: records big enough to cross several page boundaries
    let message = vec![b'x'; 3 * XLOG_BLCKSZ];
    let start = Lsn(seg_start);
    let mut wal = Vec::new();
    let generator = WalGenerator::new(LogicalMessageGenerator::new(c"prefix", &message), start);
    for (_lsn, bytes) in generator.take(3) {
        wal.extend_from_slice(&bytes);
    }
    let pages: Vec<u16> = wal.chunks(XLOG_BLCKSZ).map(xlp_info).collect();
    assert!(pages.len() > 4, "the records cross page boundaries");
    for (i, info) in pages.iter().enumerate() {
        if MY_PGVERSION >= PgMajorVersion::PG19 {
            assert_eq!(info & BIT_0X0004, 0, "page {i} has xlp_info {info:#06x}");
        } else {
            assert_ne!(info & BIT_0X0004, 0, "page {i} has xlp_info {info:#06x}");
        }
    }
}
