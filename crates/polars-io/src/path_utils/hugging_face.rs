// Hugging Face path resolution support

use std::borrow::Cow;
use std::sync::Arc;

use polars_error::{PolarsResult, polars_bail, to_compute_err};
use polars_utils::pl_path::PlRefPath;

use crate::cloud::{
    CloudConfig, CloudOptions, Matcher, USER_AGENT, extract_prefix_expansion,
    try_build_http_header_map_from_items_slice,
};
use crate::path_utils::{BytesPerSource, HiveIdxTracker};
use crate::pl_async::with_concurrency_budget;
use crate::utils::{URL_ENCODE_CHARSET, decode_json_response};

/// Percent-encoding character set for HF Hub paths.
///
/// This is URL_ENCODE_CHARSET with slashes preserved - by not encoding slashes,
/// the API request will be counted under a higher "resolvers" ratelimit of (3000/5min)
/// compared to the default "pages" limit of (100/5min limit).
///
/// ref <https://github.com/pola-rs/polars/issues/25389>
const HF_PATH_ENCODE_CHARSET: &percent_encoding::AsciiSet = &URL_ENCODE_CHARSET.remove(b'/');

const DEFAULT_HF_ENDPOINT: &str = "https://huggingface.co";

fn hf_endpoint() -> String {
    std::env::var("HF_ENDPOINT")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_HF_ENDPOINT.to_string())
}

#[derive(Debug, PartialEq)]
pub(crate) struct HFPathParts {
    pub(crate) bucket: String,
    pub(crate) repository: String,
    pub(crate) revision: String,
    /// Path relative to the repository root.
    pub(crate) path: String,
}

struct HFRepoLocation {
    is_bucket: bool,
    api_base_path: String,
    download_base_path: String,
}

impl HFRepoLocation {
    fn with_endpoint(endpoint: &str, bucket: &str, repository: &str, revision: &str) -> Self {
        let endpoint = endpoint.trim_end_matches('/');
        let is_bucket = bucket == "buckets";

        // * Don't percent-encode bucket/repository - they are path segments where
        //   slashes are separators. E.g. "HuggingFaceFW/fineweb-2" must stay as-is.
        // * DO encode revision - slashes in revisions like "refs/convert/parquet"
        //   are part of the revision name, not path separators.
        //   See: https://github.com/pola-rs/polars/issues/25389
        // * "buckets" URIs have no revision segment in their URLs.
        let (api_base_path, download_base_path) = if is_bucket {
            (
                format!("{endpoint}/api/{bucket}/{repository}/tree/"),
                format!("{endpoint}/{bucket}/{repository}/resolve/"),
            )
        } else {
            let encoded_revision =
                percent_encoding::percent_encode(revision.as_bytes(), URL_ENCODE_CHARSET);
            (
                format!("{endpoint}/api/{bucket}/{repository}/tree/{encoded_revision}/"),
                format!("{endpoint}/{bucket}/{repository}/resolve/{encoded_revision}/"),
            )
        };

        Self {
            is_bucket,
            api_base_path,
            download_base_path,
        }
    }

    fn get_file_uri(&self, rel_path: &str) -> String {
        format!(
            "{}{}",
            self.download_base_path,
            percent_encoding::percent_encode(rel_path.as_bytes(), HF_PATH_ENCODE_CHARSET)
        )
    }

    fn get_api_uri(&self, rel_path: &str) -> String {
        if self.is_bucket {
            let trimmed = rel_path.trim_end_matches('/');
            if trimmed.is_empty() {
                return self.api_base_path.trim_end_matches('/').to_string();
            }
            return format!(
                "{}{}",
                self.api_base_path,
                percent_encoding::percent_encode(trimmed.as_bytes(), HF_PATH_ENCODE_CHARSET)
            );
        }
        format!(
            "{}{}",
            self.api_base_path,
            percent_encoding::percent_encode(rel_path.as_bytes(), HF_PATH_ENCODE_CHARSET)
        )
    }
}

impl HFPathParts {
    /// Extracts path components from a hugging face path:
    /// * `hf:// [datasets | spaces | models] / {username} / {reponame} [@ {revision}] / {path from root}`
    /// * `hf:// buckets / {namespace} / {name} / {path from root}` (no `@revision`)
    pub(crate) fn try_from_uri(uri: &str) -> PolarsResult<Self> {
        let Some(this) = (|| {
            if !uri.starts_with("hf://") {
                return None;
            }
            let uri = &uri[5..];

            let i = memchr::memchr(b'/', uri.as_bytes())?;
            let bucket = uri.get(..i)?.to_string();
            let uri = uri.get(1 + i..)?;

            let ns_end = memchr::memchr(b'/', uri.as_bytes())?;
            if ns_end == 0 {
                return None;
            }
            let after_ns = uri.get(1 + ns_end..)?;
            if after_ns.is_empty() {
                return None;
            }
            let name_end = memchr::memchr(b'/', after_ns.as_bytes()).unwrap_or(after_ns.len());
            if name_end == 0 {
                return None;
            }
            let repo_end = 1 + ns_end + name_end;
            let repository = uri.get(..repo_end)?;
            let uri = uri.get(1 + repo_end..).unwrap_or("");

            let (repository, revision) = if bucket == "buckets" {
                (repository.to_string(), String::new())
            } else if let Some(i) = memchr::memchr(b'@', repository.as_bytes()) {
                (repository[..i].to_string(), repository[1 + i..].to_string())
            } else {
                (repository.to_string(), "main".to_string())
            };

            let path = uri.to_string();

            Some(HFPathParts {
                bucket,
                repository,
                revision,
                path,
            })
        })() else {
            polars_bail!(ComputeError: "invalid Hugging Face path: {}", uri);
        };

        const BUCKETS: [&str; 4] = ["datasets", "spaces", "buckets", "models"];
        if !BUCKETS.contains(&this.bucket.as_str()) {
            polars_bail!(
                ComputeError: "hugging face uri bucket must be one of {:?}, got {} instead.",
                BUCKETS,
                this.bucket
            );
        }

        if this.bucket == "buckets" && this.repository.contains('@') {
            polars_bail!(
                ComputeError: "hugging face bucket URIs do not support @revision: {}",
                uri
            );
        }

        Ok(this)
    }

    pub(crate) fn is_bucket(&self) -> bool {
        self.bucket == "buckets"
    }

    pub(crate) fn repo_type_singular(&self) -> &str {
        self.bucket.strip_suffix('s').unwrap_or(&self.bucket)
    }

    /// Canonical bucket/repo root URI, e.g. `hf://buckets/ns/name` or `hf://datasets/ns/repo@rev`.
    pub(crate) fn root_uri(&self) -> String {
        if self.is_bucket() || self.revision.is_empty() || self.revision == "main" {
            format!("hf://{}/{}", self.bucket, self.repository)
        } else {
            format!("hf://{}/{}@{}", self.bucket, self.repository, self.revision)
        }
    }

    /// Bucket identifier for `CloudLocation.bucket`, preserving `<type>/<ns>/<name>[@<rev>]`.
    pub(crate) fn location_bucket(&self) -> String {
        if self.is_bucket() || self.revision.is_empty() || self.revision == "main" {
            format!("{}/{}", self.bucket, self.repository)
        } else {
            format!("{}/{}@{}", self.bucket, self.repository, self.revision)
        }
    }
}

#[derive(Debug, serde::Deserialize)]
struct HFAPIResponse {
    #[serde(rename = "type")]
    type_: String,
    path: String,
    #[serde(default)]
    size: u64,
}

impl HFAPIResponse {
    fn is_file(&self) -> bool {
        self.type_ == "file"
    }
}

/// API response is paginated with a `link` header.
/// * https://huggingface.co/docs/hub/en/api#get-apidatasets
/// * https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api?apiVersion=2022-11-28#using-link-headers
struct GetPages<'a> {
    client: &'a reqwest::Client,
    uri: Option<String>,
}

impl GetPages<'_> {
    async fn next(&mut self) -> Option<PolarsResult<bytes::Bytes>> {
        let uri = self.uri.take()?;

        Some(
            async {
                let resp = with_concurrency_budget(1, || async {
                    self.client.get(&uri).send().await.map_err(to_compute_err)
                })
                .await?;

                let status = resp.status();
                if !status.is_success() {
                    let body = resp.text().await.unwrap_or_default();
                    polars_bail!(
                        ComputeError: "Hugging Face API request failed (HTTP {}): {} ({})",
                        status.as_u16(),
                        body.chars().take(256).collect::<String>(),
                        uri
                    );
                }

                self.uri = resp
                    .headers()
                    .get("link")
                    .and_then(|x| Self::find_link(x.as_bytes(), "next".as_bytes()))
                    .transpose()?;

                let resp_bytes = resp.bytes().await.map_err(to_compute_err)?;

                Ok(resp_bytes)
            }
            .await,
        )
    }

    fn find_link(mut link: &[u8], rel: &[u8]) -> Option<PolarsResult<String>> {
        // "<https://...>; rel=\"next\", <https://...>; rel=\"last\""
        while !link.is_empty() {
            let i = memchr::memchr(b'<', link)?;
            link = link.get(1 + i..)?;
            let i = memchr::memchr(b'>', link)?;
            let uri = &link[..i];
            link = link.get(1 + i..)?;

            while !link.starts_with("rel=\"".as_bytes()) {
                link = link.get(1..)?
            }

            // rel="next"
            link = link.get(5..)?;
            let i = memchr::memchr(b'"', link)?;

            if &link[..i] == rel {
                return Some(
                    std::str::from_utf8(uri)
                        .map_err(to_compute_err)
                        .map(ToString::to_string),
                );
            }
        }

        None
    }
}

pub(super) async fn expand_paths_hf(
    paths: &[PlRefPath],
    check_directory_level: bool,
    cloud_options: &mut Option<CloudOptions>,
    glob: bool,
) -> PolarsResult<(usize, Vec<PlRefPath>, BytesPerSource)> {
    assert!(!paths.is_empty());

    // Ensure ambient HF credentials are resolved for Rust callers that pass cloud_options = None
    // so both tree/HEAD requests and downstream CloudType::Http reads authenticate private repos/buckets.
    if cloud_options.is_none() {
        let resolved = CloudOptions::from_untyped_config(
            paths[0].scheme(),
            std::iter::empty::<(&str, &str)>(),
        )?;
        if resolved.config.is_some() {
            *cloud_options = Some(resolved);
        }
    }

    let endpoint = hf_endpoint();
    let mut client_builder = reqwest::ClientBuilder::new()
        .user_agent(USER_AGENT)
        .http1_only();
    if endpoint.starts_with("https://") {
        client_builder = client_builder.https_only(true);
    }

    if let Some(CloudOptions {
        config: Some(CloudConfig::Http { headers }),
        ..
    }) = cloud_options
    {
        client_builder = client_builder.default_headers(
            try_build_http_header_map_from_items_slice(headers.as_slice())?,
        );
    }

    let client = &client_builder.build().map_err(to_compute_err)?;

    let mut out_paths: Vec<PlRefPath> = vec![];
    let mut out_sizes: Vec<u64> = vec![];
    let mut all_sizes_known = true;
    let mut hive_idx_tracker = HiveIdxTracker {
        idx: usize::MAX,
        paths,
        check_directory_level,
    };

    for (path_idx, path) in paths.iter().enumerate() {
        let path_parts = &HFPathParts::try_from_uri(path.as_str())?;
        let repo_location = &HFRepoLocation::with_endpoint(
            &endpoint,
            &path_parts.bucket,
            &path_parts.repository,
            &path_parts.revision,
        );
        let rel_path = path_parts.path.as_str();

        let (prefix, expansion) = if glob {
            extract_prefix_expansion(rel_path)?
        } else {
            (Cow::Owned(path_parts.path.clone()), None)
        };
        let expansion_matcher = &if expansion.is_some() {
            Some(Matcher::new(prefix.to_string(), expansion.as_deref())?)
        } else {
            None
        };

        let file_uri = repo_location.get_file_uri(rel_path);

        if !path_parts.path.ends_with('/') && expansion.is_none() {
            // Confirm that this is a file using a HEAD request.
            let resp = with_concurrency_budget(1, || async {
                client.head(&file_uri).send().await.map_err(to_compute_err)
            })
            .await?;
            if resp.status() == 200 {
                hive_idx_tracker.update(0, path_idx)?;
                out_paths.push(PlRefPath::new(file_uri));
                let size = resp
                    .headers()
                    .get("x-linked-size")
                    .or_else(|| resp.headers().get(reqwest::header::CONTENT_LENGTH))
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                if let Some(sz) = size {
                    out_sizes.push(sz);
                } else {
                    all_sizes_known = false;
                }
                continue;
            }
        }

        hive_idx_tracker.update(file_uri.len(), path_idx)?;

        let uri = format!("{}?recursive=true", repo_location.get_api_uri(&prefix));
        let mut gp = GetPages {
            uri: Some(uri),
            client,
        };

        let sort_start_idx = out_paths.len();
        let mut page_entries: Vec<(PlRefPath, u64)> = vec![];
        // When listing a directory with a trailing slash on buckets (where a file `foo`
        // and directory `foo/` can coexist), ensure entries are strictly inside `rel_path`.
        let dir_prefix_filter = (repo_location.is_bucket
            && expansion_matcher.is_none()
            && rel_path.ends_with('/'))
        .then_some(rel_path);

        while let Some(bytes) = gp.next().await {
            let bytes = bytes?;
            let response: Vec<HFAPIResponse> = decode_json_response(bytes.as_ref())?;

            for entry in response {
                // Only include files with size > 0
                if entry.is_file() && entry.size > 0 {
                    if let Some(dir_prefix) = dir_prefix_filter
                        && !entry.path.starts_with(dir_prefix)
                    {
                        continue;
                    }
                    let matches = if let Some(matcher) = expansion_matcher {
                        matcher.is_matching(entry.path.as_str())
                    } else {
                        true
                    };

                    if matches {
                        page_entries.push((
                            PlRefPath::new(repo_location.get_file_uri(&entry.path)),
                            entry.size,
                        ));
                    }
                }
            }
        }

        page_entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (p, sz) in page_entries {
            out_paths.push(p);
            out_sizes.push(sz);
        }
        let _ = sort_start_idx;
    }

    let bytes_per_source = if all_sizes_known && out_sizes.len() == out_paths.len() {
        Some(Arc::<[u64]>::from(out_sizes))
    } else {
        None
    };

    Ok((hive_idx_tracker.idx, out_paths, bytes_per_source))
}

#[cfg(test)]
mod tests {

    #[test]
    fn test_hf_path_from_uri() {
        use super::HFPathParts;

        let uri = "hf://datasets/pola-rs/polars/README.md";
        let expect = HFPathParts {
            bucket: "datasets".into(),
            repository: "pola-rs/polars".into(),
            revision: "main".into(),
            path: "README.md".into(),
        };

        assert_eq!(HFPathParts::try_from_uri(uri).unwrap(), expect);

        let uri = "hf://spaces/pola-rs/polars@~parquet/";
        let expect = HFPathParts {
            bucket: "spaces".into(),
            repository: "pola-rs/polars".into(),
            revision: "~parquet".into(),
            path: "".into(),
        };

        assert_eq!(HFPathParts::try_from_uri(uri).unwrap(), expect);

        let uri = "hf://spaces/pola-rs/polars@~parquet";
        let expect = HFPathParts {
            bucket: "spaces".into(),
            repository: "pola-rs/polars".into(),
            revision: "~parquet".into(),
            path: "".into(),
        };

        assert_eq!(HFPathParts::try_from_uri(uri).unwrap(), expect);

        for uri in [
            "://",
            "s3://",
            "https://",
            "hf://",
            "hf:///",
            "hf:////",
            "hf://datasets/a",
            "hf://datasets/a/",
            "hf://bucket/a/b/c",
            "hf://buckets//name/file",
            "hf://buckets/ns//file",
        ] {
            let out = HFPathParts::try_from_uri(uri);
            if out.is_err() {
                continue;
            }
            panic!("expected err result for uri {uri} instead of {out:?}");
        }
    }

    #[test]
    fn test_get_pages_find_next_link() {
        use super::GetPages;
        let link = r#"<https://api.github.com/repositories/263727855/issues?page=3>; rel="next", <https://api.github.com/repositories/263727855/issues?page=7>; rel="last""#.as_bytes();

        assert_eq!(
            GetPages::find_link(link, "next".as_bytes()).map(Result::unwrap),
            Some("https://api.github.com/repositories/263727855/issues?page=3".into()),
        );

        assert_eq!(
            GetPages::find_link(link, "last".as_bytes()).map(Result::unwrap),
            Some("https://api.github.com/repositories/263727855/issues?page=7".into()),
        );

        assert_eq!(
            GetPages::find_link(link, "non-existent".as_bytes()).map(Result::unwrap),
            None,
        );
    }

    #[test]
    fn test_hf_url_encoding() {
        use super::HFRepoLocation;

        let loc = HFRepoLocation::with_endpoint(
            "https://huggingface.co",
            "datasets",
            "HuggingFaceFW/fineweb-2",
            "main",
        );

        assert_eq!(
            loc.api_base_path,
            "https://huggingface.co/api/datasets/HuggingFaceFW/fineweb-2/tree/main/"
        );
        assert_eq!(
            loc.download_base_path,
            "https://huggingface.co/datasets/HuggingFaceFW/fineweb-2/resolve/main/"
        );

        let file_uri = loc.get_file_uri("data/aai_Latn/train/000_00000.parquet");
        assert_eq!(
            file_uri,
            "https://huggingface.co/datasets/HuggingFaceFW/fineweb-2/resolve/main/data/aai_Latn/train/000_00000.parquet"
        );

        let file_uri = loc.get_file_uri(
            "hive_dates/date1=2024-01-01/date2=2023-01-01 00:00:00.000000/00000000.parquet",
        );
        assert_eq!(
            file_uri,
            "https://huggingface.co/datasets/HuggingFaceFW/fineweb-2/resolve/main/hive_dates/date1%3D2024-01-01/date2%3D2023-01-01%2000%3A00%3A00.000000/00000000.parquet"
        );

        let file_uri = loc.get_file_uri("special-chars/[*.parquet");
        assert_eq!(
            file_uri,
            "https://huggingface.co/datasets/HuggingFaceFW/fineweb-2/resolve/main/special-chars/%5B%2A.parquet"
        );

        let loc = HFRepoLocation::with_endpoint(
            "https://huggingface.co",
            "datasets",
            "user/repo",
            "refs/convert/parquet",
        );
        assert_eq!(
            loc.api_base_path,
            "https://huggingface.co/api/datasets/user/repo/tree/refs%2Fconvert%2Fparquet/"
        );
        assert_eq!(
            loc.download_base_path,
            "https://huggingface.co/datasets/user/repo/resolve/refs%2Fconvert%2Fparquet/"
        );
    }

    #[test]
    fn test_hf_bucket_path_from_uri() {
        use super::HFPathParts;

        let uri = "hf://buckets/davanstrien/polars-hf-wheels/sweep-2026-10-01/fw/set0/00.parquet";
        let parts = HFPathParts::try_from_uri(uri).unwrap();
        assert_eq!(
            parts,
            HFPathParts {
                bucket: "buckets".into(),
                repository: "davanstrien/polars-hf-wheels".into(),
                revision: "".into(),
                path: "sweep-2026-10-01/fw/set0/00.parquet".into(),
            }
        );
        assert_eq!(parts.root_uri(), "hf://buckets/davanstrien/polars-hf-wheels");
        assert_eq!(
            parts.location_bucket(),
            "buckets/davanstrien/polars-hf-wheels"
        );

        for uri in [
            "hf://buckets/ns/name@v1/file",
            "hf://buckets/ns/name@main",
            "hf://buckets/ns@v1/name/file",
        ] {
            assert!(HFPathParts::try_from_uri(uri).is_err());
        }
    }

    #[test]
    fn test_hf_bucket_url_formation_and_directory_entry_deserialize() {
        use super::{HFAPIResponse, HFRepoLocation};

        let loc = HFRepoLocation::with_endpoint("https://huggingface.co", "buckets", "ns/name", "");
        assert_eq!(
            loc.api_base_path,
            "https://huggingface.co/api/buckets/ns/name/tree/"
        );
        assert_eq!(
            loc.download_base_path,
            "https://huggingface.co/buckets/ns/name/resolve/"
        );
        assert_eq!(
            loc.get_file_uri("dir/file.parquet"),
            "https://huggingface.co/buckets/ns/name/resolve/dir/file.parquet"
        );
        assert_eq!(
            loc.get_api_uri("dir/"),
            "https://huggingface.co/api/buckets/ns/name/tree/dir"
        );
        assert_eq!(
            loc.get_api_uri(""),
            "https://huggingface.co/api/buckets/ns/name/tree"
        );

        // Directory entries in bucket /tree JSON may omit `size`.
        let entries: Vec<HFAPIResponse> =
            serde_json::from_str(r#"[{"type":"directory","path":"subdir"}]"#).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].is_file());
        assert_eq!(entries[0].size, 0);
    }
}
