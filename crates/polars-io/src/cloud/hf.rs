//! Hugging Face cloud storage support via OpenDAL.
//!
//! Provides an [`ObjectStore`] implementation for `hf://` URLs by bridging
//! OpenDAL's HF backend through `object_store_opendal`:
//! - Reads use HTTP range requests (fast Parquet scans; resolve caching stays off
//!   on writable cached stores to avoid stale read-after-overwrite).
//! - Writes stream directly through `hf-xet` into Xet CAS and register via the
//!   bucket `/batch` (or repo git LFS) API with zero local staging.
//!
//! Gated behind `#[cfg(feature = "hf")]`.

use std::fmt::{Display, Formatter};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use polars_error::{PolarsResult, to_compute_err};
use polars_utils::pl_path::PlRefPath;

use super::options::CloudOptions;
use crate::path_utils::hugging_face::HFPathParts;

/// Thin wrapper around [`object_store_opendal::OpendalStore`] that preserves
/// literal Polars object paths (including `%XX` and Hive-encoded `%2F` segments).
///
/// Polars builds `Path` via `Path::parse` (preserving literal `%`), whereas
/// `OpendalStore::opendal_path` percent-decodes `Path::as_ref()` and rejects `%2F`.
/// Encoding via `Path::from(location.as_ref())` percent-encodes `%` -> `%25` while
/// preserving `/` separators so OpenDAL receives the exact literal key.
#[derive(Debug)]
struct HfLiteralPathStore {
    inner: object_store_opendal::OpendalStore,
}

impl HfLiteralPathStore {
    fn encode_path(path: &Path) -> Path {
        Path::from(path.as_ref())
    }

    fn decode_meta(mut meta: ObjectMeta) -> ObjectMeta {
        // OpendalStore encodes returned locations via Path::from(raw); parse back literally
        // if percent-decoded matches a valid Path.
        if let Ok(decoded) = percent_encoding::percent_decode_str(meta.location.as_ref()).decode_utf8()
            && let Ok(parsed) = Path::parse(decoded.as_ref())
        {
            meta.location = parsed;
        }
        meta
    }
}

impl Display for HfLiteralPathStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.inner, f)
    }
}

#[async_trait]
impl ObjectStore for HfLiteralPathStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let encoded = Self::encode_path(location);
        self.inner.put_opts(&encoded, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let encoded = Self::encode_path(location);
        self.inner.put_multipart_opts(&encoded, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let encoded = Self::encode_path(location);
        let mut res = self.inner.get_opts(&encoded, options).await?;
        res.meta = Self::decode_meta(res.meta);
        Ok(res)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let encoded = Self::encode_path(location);
        self.inner.get_ranges(&encoded, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let encoded = locations.map(|res| res.map(|p| Self::encode_path(&p)));
        self.inner
            .delete_stream(encoded.boxed())
            .map(|res| {
                res.map(|p| {
                    percent_encoding::percent_decode_str(p.as_ref())
                        .decode_utf8()
                        .ok()
                        .and_then(|s| Path::parse(s.as_ref()).ok())
                        .unwrap_or(p)
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let encoded = prefix.map(Self::encode_path);
        self.inner
            .list(encoded.as_ref())
            .map(|res| res.map(Self::decode_meta))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let encoded = prefix.map(Self::encode_path);
        let mut res = self.inner.list_with_delimiter(encoded.as_ref()).await?;
        res.objects = res.objects.into_iter().map(Self::decode_meta).collect();
        Ok(res)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let from_enc = Self::encode_path(from);
        let to_enc = Self::encode_path(to);
        self.inner.copy_opts(&from_enc, &to_enc, options).await
    }
}

/// Parse an `hf://` URL and build an [`ObjectStore`] backed by OpenDAL.
///
/// Supported URL formats:
/// - `hf://buckets/<namespace>/<name>[/<path>]`
/// - `hf://datasets/<namespace>/<name>[@<revision>][/<path>]`
/// - `hf://models/<namespace>/<name>[@<revision>][/<path>]`
/// - `hf://spaces/<namespace>/<name>[@<revision>][/<path>]`
pub fn build_hf(
    url: PlRefPath,
    options: Option<&CloudOptions>,
) -> PolarsResult<Arc<dyn ObjectStore>> {
    let parts = HFPathParts::try_from_uri(url.as_str())?;

    // Use HTTP range reads for Parquet scans (XET range streams are slow on sparse ranges),
    // and leave resolve cache disabled on cached writable stores to avoid stale read-after-write.
    let mut builder = opendal::services::Hf::default()
        .repo_type(parts.repo_type_singular())
        .repo_id(&parts.repository)
        .download_mode("http")
        .enable_resolve_cache(false);

    if !parts.is_bucket() && !parts.revision.is_empty() {
        builder = builder.revision(&parts.revision);
    }

    // Only pass an explicit token from CloudOptions; otherwise let OpenDAL's
    // HfBuilder::hf_token() resolve HF_TOKEN, HF_TOKEN_PATH, HF_HUB_DISABLE_IMPLICIT_TOKEN,
    // and $HF_HOME / $XDG_CACHE_HOME token files consistently.
    if let Some(token) = extract_explicit_hf_token(options) {
        builder = builder.token(&token);
    }

    let op = opendal::Operator::new(builder)
        .map_err(to_compute_err)?
        .layer(opendal::layers::RetryLayer::new());

    Ok(Arc::new(HfLiteralPathStore {
        inner: object_store_opendal::OpendalStore::new(op),
    }) as Arc<dyn ObjectStore>)
}

/// Extract an explicit HF Bearer token passed via `CloudOptions` (`storage_options`).
fn extract_explicit_hf_token(cloud_options: Option<&CloudOptions>) -> Option<String> {
    #[cfg(feature = "http")]
    if let Some(opts) = cloud_options {
        if let Some(super::options::CloudConfig::Http { headers }) = &opts.config {
            for (key, value) in headers {
                if key.eq_ignore_ascii_case("authorization") {
                    if let Some(token) = value.strip_prefix("Bearer ") {
                        let token = token.trim();
                        if !token.is_empty() {
                            return Some(token.to_string());
                        }
                    }
                }
            }
        }
    }

    #[cfg(not(feature = "http"))]
    let _ = cloud_options;

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::CloudType;

    #[test]
    fn test_hf_cloud_type_is_writable() {
        assert!(CloudType::Hf.is_writable());
    }

    #[test]
    fn test_build_hf_valid_bucket_url() {
        let url = PlRefPath::new("hf://buckets/myorg/mybucket/path/file.parquet");
        let result = build_hf(url, None);
        assert!(result.is_ok(), "expected Ok, got: {result:?}");
    }

    #[test]
    fn test_build_hf_valid_dataset_url_with_revision() {
        let url = PlRefPath::new("hf://datasets/user/dataset-name@dev/train.parquet");
        let result = build_hf(url, None);
        assert!(result.is_ok(), "expected Ok, got: {result:?}");
    }

    #[test]
    fn test_build_hf_invalid_url_no_repo() {
        let url = PlRefPath::new("hf://buckets/only-namespace");
        let result = build_hf(url, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_build_hf_bucket_rejects_revision() {
        let url = PlRefPath::new("hf://buckets/myorg/mybucket@main/file.parquet");
        let result = build_hf(url, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_literal_path_encoding_preserves_percent_and_hive_slashes() {
        let raw = Path::parse("col=a%2Fb/00000000.parquet").unwrap();
        let encoded = HfLiteralPathStore::encode_path(&raw);
        assert_eq!(encoded.as_ref(), "col=a%252Fb/00000000.parquet");
        let decoded = percent_encoding::percent_decode_str(encoded.as_ref())
            .decode_utf8()
            .unwrap();
        assert_eq!(decoded, "col=a%2Fb/00000000.parquet");
    }

    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_live_public_bucket_read_and_expand() {
        use crate::cloud::build_object_store;
        use crate::path_utils::expand_paths;

        let uri = PlRefPath::new(
            "hf://buckets/davanstrien/polars-hf-wheels/sweep-2026-10-01/fw/set8/05.parquet",
        );

        let (loc, store) = build_object_store(uri.clone(), None, false).await.unwrap();
        assert_eq!(loc.bucket.as_str(), "buckets/davanstrien/polars-hf-wheels");
        assert_eq!(loc.prefix, "sweep-2026-10-01/fw/set8/05.parquet");
        let obj_path = crate::cloud::object_path_from_str(&loc.prefix).unwrap();
        let magic = store
            .get_range(
                &obj_path,
                0..4,
                crate::cloud::concurrency_config::FetchConfig::random_access(),
            )
            .await
            .expect("range read failed");
        assert_eq!(magic.as_slice(), b"PAR1");

        let mut opts = None;
        let expanded = expand_paths(&[uri], false, &[], &mut opts).await.unwrap();
        assert_eq!(expanded.len(), 1);
        assert_eq!(
            expanded[0].as_str(),
            "https://huggingface.co/buckets/davanstrien/polars-hf-wheels/resolve/sweep-2026-10-01/fw/set8/05.parquet"
        );

        let glob_uri = PlRefPath::new(
            "hf://buckets/davanstrien/polars-hf-wheels/sweep-2026-10-01/fw/set8/*.parquet",
        );
        let mut opts = None;
        let glob_expanded = expand_paths(&[glob_uri], true, &[], &mut opts)
            .await
            .unwrap();
        assert_eq!(glob_expanded.len(), 6);
    }

    #[tokio::test]
    #[ignore = "requires network access and HF_POLARS_TEST_BUCKET + HF_TOKEN"]
    async fn test_live_bucket_write_read_roundtrip() {
        use std::num::NonZeroUsize;
        use std::time::{Instant, SystemTime, UNIX_EPOCH};

        use bytes::Bytes;
        use object_store::ObjectStoreExt;

        use crate::cloud::build_object_store;
        use crate::cloud::cloud_writer::CloudWriter;

        let bucket = std::env::var("HF_POLARS_TEST_BUCKET")
            .expect("set HF_POLARS_TEST_BUCKET=namespace/bucket");
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        // Exercise Hive-style `%2F` segment to verify HfLiteralPathStore roundtrip.
        let path_str = format!(
            "hf://buckets/{bucket}/polars-poc/part=a%2Fb/roundtrip-{}-{ts}.bin",
            std::process::id()
        );
        let uri = PlRefPath::new(path_str);

        let t0 = Instant::now();
        let (loc, store) = build_object_store(uri.clone(), None, false).await.unwrap();
        let t_store = t0.elapsed();
        let obj_path = crate::cloud::object_path_from_str(&loc.prefix).unwrap();

        let payload = Bytes::from_static(b"polars-2.2-opendal-xet-roundtrip-payload");
        let t1 = Instant::now();
        let mut writer = CloudWriter::new(
            store.clone(),
            obj_path.clone(),
            None,
            NonZeroUsize::new(4).unwrap(),
            None,
        );
        writer.write_all_owned(payload.clone()).await.unwrap();
        let t_write = t1.elapsed();

        let t2 = Instant::now();
        let outcome: PolarsResult<()> = async {
            writer.finish().await?;
            let t_finish = t2.elapsed();

            let t3 = Instant::now();
            let read_back = store
                .get_range(
                    &obj_path,
                    0..payload.len(),
                    crate::cloud::concurrency_config::FetchConfig::random_access(),
                )
                .await?;
            let t_read = t3.elapsed();
            assert_eq!(read_back.as_slice(), payload.as_ref());

            eprintln!(
                "phase timings: build_store={t_store:?} write={t_write:?} finish={t_finish:?} read={t_read:?}"
            );
            Ok(())
        }
        .await;

        let t4 = Instant::now();
        let del_res = store.to_dyn_object_store().await.delete(&obj_path).await;
        eprintln!("cleanup delete={:?} ok={}", t4.elapsed(), del_res.is_ok());

        outcome.unwrap();
        del_res.unwrap();
    }
}
