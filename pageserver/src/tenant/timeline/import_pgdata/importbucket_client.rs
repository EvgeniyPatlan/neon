use std::ops::Bound;
use std::sync::Arc;

use anyhow::Context;
use bytes::Bytes;
use postgres_ffi::{PgMajorVersion, dispatch_pgversion};
use remote_storage::{
    Download, DownloadError, DownloadKind, DownloadOpts, GenericRemoteStorage, Listing,
    ListingObject, RemotePath, RemoteStorageConfig,
};
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument};
use utils::lsn::Lsn;

use super::index_part_format;
use crate::assert_u64_eq_usize::U64IsUsize;
use crate::config::PageServerConf;

pub async fn new(
    conf: &'static PageServerConf,
    location: &index_part_format::Location,
    cancel: CancellationToken,
) -> Result<RemoteStorageWrapper, anyhow::Error> {
    // Downloads should be reasonably sized. We do ranged reads for relblock raw data
    // and full reads for SLRU segments which are bounded by Postgres.
    let timeout = RemoteStorageConfig::DEFAULT_TIMEOUT;
    let location_storage = match location {
        #[cfg(feature = "testing")]
        index_part_format::Location::LocalFs { path } => {
            GenericRemoteStorage::LocalFs(remote_storage::LocalFs::new(path.clone(), timeout)?)
        }
        index_part_format::Location::AwsS3 {
            region,
            bucket,
            key,
        } => {
            // TODO: think about security implications of letting the client specify the bucket & prefix.
            // It's the most flexible right now, but, possibly we want to move bucket name into PS conf
            // and force the timeline_id into the prefix?
            GenericRemoteStorage::AwsS3(Arc::new(
                remote_storage::S3Bucket::new(
                    &remote_storage::S3Config {
                        bucket_name: bucket.clone(),
                        prefix_in_bucket: Some(key.clone()),
                        bucket_region: region.clone(),
                        endpoint: conf
                            .import_pgdata_aws_endpoint_url
                            .clone()
                            .map(|url| url.to_string()), //  by specifying None here, remote_storage/aws-sdk-rust will infer from env
                        // This matches the default import job concurrency. This is managed
                        // separately from the usual S3 client, but the concern here is bandwidth
                        // usage.
                        concurrency_limit: 128.try_into().unwrap(),
                        max_keys_per_list_response: Some(1000),
                        upload_storage_class: None, // irrelevant
                    },
                    timeout,
                )
                .await
                .context("setup s3 bucket")?,
            ))
        }
    };
    let storage_wrapper = RemoteStorageWrapper::new(location_storage, cancel);
    Ok(storage_wrapper)
}

/// Wrap [`remote_storage`] APIs to make it look a bit more like a filesystem API
/// such as [`tokio::fs`], which was used in the original implementation of the import code.
#[derive(Clone)]
pub struct RemoteStorageWrapper {
    storage: GenericRemoteStorage,
    cancel: CancellationToken,
}

impl RemoteStorageWrapper {
    pub fn new(storage: GenericRemoteStorage, cancel: CancellationToken) -> Self {
        Self { storage, cancel }
    }

    #[instrument(level = tracing::Level::DEBUG, skip_all, fields(%path))]
    pub async fn listfilesindir(
        &self,
        path: &RemotePath,
    ) -> Result<Vec<(RemotePath, usize)>, DownloadError> {
        assert!(
            path.object_name().is_some(),
            "must specify dirname, without trailing slash"
        );
        let path = path.add_trailing_slash();

        let res = crate::tenant::remote_timeline_client::download::download_retry_forever(
            || async {
                let Listing { keys, prefixes: _ } = self
                    .storage
                    .list(
                        Some(&path),
                        remote_storage::ListingMode::WithDelimiter,
                        None,
                        &self.cancel,
                    )
                    .await?;
                let res = keys
                    .into_iter()
                    .map(|ListingObject { key, size, .. }| (key, size.into_usize()))
                    .collect();
                Ok(res)
            },
            &format!("listfilesindir {path:?}"),
            &self.cancel,
        )
        .await;
        debug!(?res, "returning");
        res
    }

    #[instrument(level = tracing::Level::DEBUG, skip_all, fields(%path))]
    pub async fn listdir(&self, path: &RemotePath) -> Result<Vec<RemotePath>, DownloadError> {
        assert!(
            path.object_name().is_some(),
            "must specify dirname, without trailing slash"
        );
        let path = path.add_trailing_slash();

        let res = crate::tenant::remote_timeline_client::download::download_retry_forever(
            || async {
                let Listing { keys, prefixes } = self
                    .storage
                    .list(
                        Some(&path),
                        remote_storage::ListingMode::WithDelimiter,
                        None,
                        &self.cancel,
                    )
                    .await?;
                let res = keys
                    .into_iter()
                    .map(|ListingObject { key, .. }| key)
                    .chain(prefixes.into_iter())
                    .collect();
                Ok(res)
            },
            &format!("listdir {path:?}"),
            &self.cancel,
        )
        .await;
        debug!(?res, "returning");
        res
    }

    #[instrument(level = tracing::Level::DEBUG, skip_all, fields(%path))]
    pub async fn get(&self, path: &RemotePath) -> Result<Bytes, DownloadError> {
        let res = crate::tenant::remote_timeline_client::download::download_retry_forever(
            || async {
                let Download {
                    download_stream, ..
                } = self
                    .storage
                    .download(path, &DownloadOpts::default(), &self.cancel)
                    .await?;
                let mut reader = tokio_util::io::StreamReader::new(download_stream);

                // XXX optimize this, can we get the capacity hint from somewhere?
                let mut buf = Vec::new();
                tokio::io::copy_buf(&mut reader, &mut buf).await?;
                Ok(Bytes::from(buf))
            },
            &format!("download {path:?}"),
            &self.cancel,
        )
        .await;
        debug!(len = res.as_ref().ok().map(|buf| buf.len()), "done");
        res
    }

    #[instrument(level = tracing::Level::DEBUG, skip_all, fields(%path))]
    pub async fn get_json<T: DeserializeOwned>(
        &self,
        path: &RemotePath,
    ) -> Result<Option<T>, DownloadError> {
        let buf = match self.get(path).await {
            Ok(buf) => buf,
            Err(DownloadError::NotFound) => return Ok(None),
            Err(err) => return Err(err),
        };
        let res = serde_json::from_slice(&buf)
            .context("serialize")
            // TODO: own error type
            .map_err(DownloadError::Other)?;
        Ok(Some(res))
    }

    #[instrument(level = tracing::Level::DEBUG, skip_all, fields(%path))]
    pub async fn get_range(
        &self,
        path: &RemotePath,
        start_inclusive: u64,
        end_exclusive: u64,
    ) -> Result<Vec<u8>, DownloadError> {
        let len = end_exclusive
            .checked_sub(start_inclusive)
            .unwrap()
            .into_usize();
        let res = crate::tenant::remote_timeline_client::download::download_retry_forever(
            || async {
                let Download {
                    download_stream, ..
                } = self
                    .storage
                    .download(
                        path,
                        &DownloadOpts {
                            kind: DownloadKind::Large,
                            etag: None,
                            byte_start: Bound::Included(start_inclusive),
                            byte_end: Bound::Excluded(end_exclusive),
                            version_id: None,
                        },
                        &self.cancel)
                    .await?;
                let mut reader = tokio_util::io::StreamReader::new(download_stream);

                let mut buf = Vec::with_capacity(len);
                tokio::io::copy_buf(&mut reader, &mut buf).await?;
                Ok(buf)
            },
            &format!("download range len=0x{len:x} [0x{start_inclusive:x},0x{end_exclusive:x}) from {path:?}"),
            &self.cancel,
        )
        .await;
        debug!(len = res.as_ref().ok().map(|buf| buf.len()), "done");
        res
    }

    pub fn pgdata(&self) -> RemotePath {
        RemotePath::from_string("pgdata").unwrap()
    }

    pub async fn get_control_file(&self) -> Result<ControlFile, anyhow::Error> {
        let control_file_path = self.pgdata().join("global/pg_control");
        info!("get control file from {control_file_path}");
        let control_file_buf = self.get(&control_file_path).await?;
        ControlFile::new(control_file_buf)
    }
}

pub struct ControlFile {
    pg_version: PgMajorVersion,
    /// ControlFileData.checkPoint: the location of the last checkpoint record.
    checkpoint_lsn: Lsn,
    /// ControlFileData.checkPointCopy, encoded as this major's CheckPoint.
    checkpoint_buf: Bytes,
    control_file_buf: Bytes,
}

impl ControlFile {
    pub(crate) fn new(control_file_buf: Bytes) -> Result<Self, anyhow::Error> {
        // ControlFileData is version-specific (17 added CheckPoint.wal_level,
        // 18 added default_char_signedness, which moves crc), so find the
        // version first. system_identifier (u64), pg_control_version (u32) and
        // catalog_version_no (u32) start every version's ControlFileData.
        let catversion_bytes = control_file_buf
            .get(12..16)
            .context("control file is too short")?;
        let catversion = u32::from_ne_bytes(catversion_bytes.try_into()?);
        let pg_version = pg_version_of_catversion(catversion)?;

        postgres_ffi::check_control_file(&control_file_buf, pg_version)?;
        let (checkpoint_lsn, checkpoint_buf) = dispatch_pgversion!(pg_version, {
            let data = pgv::ControlFileData::decode(&control_file_buf)?;
            (Lsn(data.checkPoint), data.checkPointCopy.encode()?)
        });
        Ok(ControlFile {
            pg_version,
            checkpoint_lsn,
            checkpoint_buf,
            control_file_buf,
        })
    }
    pub(crate) fn base_lsn(&self) -> Lsn {
        self.checkpoint_lsn.align()
    }
    pub(crate) fn pg_version(&self) -> PgMajorVersion {
        self.pg_version
    }
    /// The checkpoint to store at CHECKPOINT_KEY.
    pub(crate) fn checkpoint_buf(&self) -> &Bytes {
        &self.checkpoint_buf
    }
    pub(crate) fn control_file_buf(&self) -> &Bytes {
        &self.control_file_buf
    }
}

fn pg_version_of_catversion(catversion: u32) -> anyhow::Result<PgMajorVersion> {
    Ok(match catversion {
        // these are from catversion.h
        202107181 => PgMajorVersion::PG14,
        202209061 => PgMajorVersion::PG15,
        202307071 => PgMajorVersion::PG16,
        202406281 => PgMajorVersion::PG17,
        202506291 => PgMajorVersion::PG18,
        202610061 => PgMajorVersion::PG19,
        catversion => {
            anyhow::bail!("unrecognized catalog version {catversion}")
        }
    })
}

#[cfg(test)]
mod tests {
    use postgres_ffi::{PgMajorVersion, dispatch_pgversion};
    use utils::lsn::Lsn;

    use super::ControlFile;

    /// A pg_control of every major must give its version, the checkpoint
    /// location and that version's encoding of the checkpoint. ControlFileData
    /// is version-specific: 18 added default_char_signedness, which moves crc.
    #[test]
    fn control_file_of_every_version() {
        for (pg_version, catversion) in [
            (PgMajorVersion::PG14, 202107181),
            (PgMajorVersion::PG15, 202209061),
            (PgMajorVersion::PG16, 202307071),
            (PgMajorVersion::PG17, 202406281),
            (PgMajorVersion::PG18, 202506291),
            (PgMajorVersion::PG19, 202610061),
        ] {
            let (buf, checkpoint_buf) = dispatch_pgversion!(pg_version, {
                let cf = pgv::ControlFileData {
                    system_identifier: 7,
                    catalog_version_no: catversion,
                    checkPoint: 0x0123_4568,
                    checkPointCopy: pgv::CheckPoint {
                        redo: 0x0123_4500,
                        nextOid: 16400,
                        ..Default::default()
                    },
                    ..Default::default()
                };
                (cf.encode(), cf.checkPointCopy.encode().unwrap())
            });
            // 19's control file records SLRU_PAGES_PER_SEGMENT, as initdb writes it
            let buf = if pg_version == PgMajorVersion::PG19 {
                let mut cf = postgres_ffi::v19::ControlFileData::decode(&buf).unwrap();
                cf.slru_pages_per_segment = postgres_ffi::pg_constants::SLRU_PAGES_PER_SEGMENT;
                cf.encode()
            } else {
                buf
            };
            let control_file =
                ControlFile::new(buf.clone()).unwrap_or_else(|e| panic!("{pg_version}: {e:#}"));
            assert_eq!(control_file.pg_version(), pg_version);
            assert_eq!(control_file.base_lsn(), Lsn(0x0123_4568));
            assert_eq!(
                control_file.checkpoint_buf(),
                &checkpoint_buf,
                "{pg_version}"
            );
            assert_eq!(control_file.control_file_buf(), &buf);
        }
    }

    /// A 19 pg_control with another SLRU_PAGES_PER_SEGMENT than the pageserver's 32 is
    /// refused when importing, naming the setting.
    #[test]
    fn control_file_v19_other_slru_pages_per_segment_refused() {
        let cf = postgres_ffi::v19::ControlFileData {
            catalog_version_no: 202610061,
            slru_pages_per_segment: 64,
            ..Default::default()
        };
        let err = ControlFile::new(cf.encode())
            .err()
            .expect("must be refused");
        let err = format!("{err:#}");
        assert!(err.contains("slru_pages_per_segment 64"), "{err}");
    }
}
