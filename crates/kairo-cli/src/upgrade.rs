use std::ffi::OsStr;
use std::fs;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, Context};
use flate2::read::GzDecoder;
use reqwest::Client;
use serde_json::Value;
use sha2::{Digest, Sha256};

const GITHUB_API_LATEST_URL: &str =
    "https://api.github.com/repos/PierreOliveira1/kairo/releases/latest";
const GITHUB_DOWNLOAD_BASE_URL: &str = "https://github.com/PierreOliveira1/kairo/releases/download";
const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_CHECKSUMS_BYTES: usize = 1024 * 1024;
const MAX_ARCHIVE_BYTES: usize = 100 * 1024 * 1024;
const MAX_BINARY_BYTES: u64 = 200 * 1024 * 1024;

pub fn target_triple() -> anyhow::Result<&'static str> {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Ok("aarch64-apple-darwin")
    } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        Ok("x86_64-apple-darwin")
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Ok("x86_64-unknown-linux-gnu")
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Ok("aarch64-unknown-linux-gnu")
    } else {
        bail!("unsupported platform for prebuilt upgrades")
    }
}

pub fn normalize_version_tag(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || trimmed.contains("..")
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        bail!("invalid release tag");
    }

    let body = trimmed.strip_prefix('v').unwrap_or(trimmed);
    if body.is_empty() {
        bail!("invalid release tag");
    }

    Ok(if trimmed.starts_with('v') {
        trimmed.to_string()
    } else {
        format!("v{trimmed}")
    })
}

pub async fn run_upgrade(check_only: bool, version: Option<String>) -> anyhow::Result<()> {
    let exe_path = std::env::current_exe().context("resolve the current kairo binary")?;
    let replaced = run_upgrade_with_endpoints(
        check_only,
        version,
        GITHUB_API_LATEST_URL,
        GITHUB_DOWNLOAD_BASE_URL,
        exe_path,
        CURRENT_VERSION,
        target_triple()?,
    )
    .await?;
    if let Some(canonical_exe) = replaced {
        refresh_installed_skills(&canonical_exe).await;
    }
    Ok(())
}

async fn refresh_installed_skills(exe: &Path) {
    let mut command = tokio::process::Command::new(exe);
    command
        .arg("install")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = match tokio::time::timeout(Duration::from_secs(15), command.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            eprintln!("warning: could not run {} install: {error}", exe.display());
            return;
        }
        Err(_) => {
            eprintln!(
                "warning: {} install timed out after 15 seconds",
                exe.display()
            );
            return;
        }
    };

    if output.status.success() {
        return;
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    let detail = stderr.trim();
    if detail.is_empty() {
        eprintln!(
            "warning: {} install exited with {}",
            exe.display(),
            output.status
        );
    } else {
        eprintln!(
            "warning: {} install exited with {}: {detail}",
            exe.display(),
            output.status
        );
    }
}

pub(crate) async fn run_upgrade_with_endpoints(
    check_only: bool,
    version: Option<String>,
    latest_api_url: &str,
    download_base_url: &str,
    exe_path: PathBuf,
    current_version: &str,
    target: &str,
) -> anyhow::Result<Option<PathBuf>> {
    let client = Client::builder()
        .timeout(Duration::from_secs(60))
        .user_agent(format!("kairo/{current_version}"))
        .build()
        .context("create the upgrade HTTP client")?;

    let explicit_version = version.is_some();
    let tag = match version {
        Some(version) => normalize_version_tag(&version)?,
        None => {
            let response = client
                .get(latest_api_url)
                .header(reqwest::header::ACCEPT, "application/vnd.github+json")
                .send()
                .await
                .map_err(http_error)?;
            if !response.status().is_success() {
                bail!(
                    "GitHub API returned HTTP status {}",
                    response.status().as_u16()
                );
            }
            let raw = response.text().await.map_err(http_error)?;
            let value: Value =
                serde_json::from_str(&raw).context("parse the latest release metadata")?;
            let tag = value
                .get("tag_name")
                .and_then(Value::as_str)
                .context("latest release metadata has no tag_name")?;
            normalize_version_tag(tag)?
        }
    };

    if !explicit_version && !is_newer_version(current_version, &tag) {
        println!("kairo v{current_version} is already up to date");
        return Ok(None);
    }

    if check_only {
        println!("update available: v{current_version} -> {tag}");
        return Ok(None);
    }

    let asset = format!("kairo-{tag}-{target}.tar.gz");
    let checksums_url = format!("{download_base_url}/{tag}/checksums.txt");
    let archive_url = format!("{download_base_url}/{tag}/{asset}");

    let checksums = download_bounded(
        &client,
        &checksums_url,
        MAX_CHECKSUMS_BYTES,
        "checksums file",
    )
    .await?;
    let archive =
        download_bounded(&client, &archive_url, MAX_ARCHIVE_BYTES, "release archive").await?;

    let checksums = String::from_utf8_lossy(&checksums);
    let expected = expected_checksum(&checksums, &asset)
        .with_context(|| format!("checksum mismatch for {asset}"))?;
    let actual = sha256_hex(&archive);
    if expected != actual {
        bail!("checksum mismatch for {asset}");
    }

    let binary = extract_kairo(&archive)?;
    let canonical_exe = replace_binary(&exe_path, &binary)?;
    println!(
        "upgraded kairo v{current_version} -> {tag} ({})",
        canonical_exe.display()
    );
    Ok(Some(canonical_exe))
}

fn is_newer_version(current: &str, candidate_tag: &str) -> bool {
    let candidate = candidate_tag.trim_start_matches('v');
    match (parse_semver(current), parse_semver(candidate)) {
        (Some(cur), Some(cand)) => cand > cur,
        _ => candidate != current,
    }
}

fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let core = raw.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn http_error(error: reqwest::Error) -> anyhow::Error {
    anyhow::anyhow!("GitHub request failed: {}", error.without_url())
}

async fn download_bounded(
    client: &Client,
    url: &str,
    limit: usize,
    label: &str,
) -> anyhow::Result<Vec<u8>> {
    let mut response = client.get(url).send().await.map_err(http_error)?;
    if !response.status().is_success() {
        bail!(
            "{label} download returned HTTP status {}",
            response.status().as_u16()
        );
    }
    if let Some(length) = response.content_length() {
        if length > limit as u64 {
            bail!("{label} exceeds {limit} bytes");
        }
    }
    let mut buffer = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(http_error)? {
        if buffer.len().saturating_add(chunk.len()) > limit {
            bail!("{label} exceeds {limit} bytes");
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer)
}

fn expected_checksum(checksums: &str, asset: &str) -> Option<String> {
    for line in checksums.lines() {
        let mut parts = line.split_whitespace();
        let Some(hash) = parts.next() else {
            continue;
        };
        let Some(name) = parts.next() else {
            continue;
        };
        let name = name.strip_prefix('*').unwrap_or(name);
        if name != asset {
            continue;
        }
        if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        return Some(hash.to_ascii_lowercase());
    }
    None
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn extract_kairo(archive: &[u8]) -> anyhow::Result<Vec<u8>> {
    let decoder = GzDecoder::new(archive);
    let mut archive = tar::Archive::new(decoder);

    for entry in archive.entries().context("read the release archive")? {
        let mut entry = entry.context("read a release archive entry")?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry.path().context("read a release archive path")?;
        if !is_kairo_entry(&path) {
            continue;
        }
        let declared_size = entry
            .header()
            .size()
            .context("read the kairo binary size from the release archive")?;
        if declared_size > MAX_BINARY_BYTES {
            bail!("kairo binary in release archive exceeds {MAX_BINARY_BYTES} bytes");
        }
        let mut binary = Vec::new();
        (&mut entry)
            .take(MAX_BINARY_BYTES.saturating_add(1))
            .read_to_end(&mut binary)
            .context("read the kairo binary from the release archive")?;
        if binary.len() as u64 > MAX_BINARY_BYTES {
            bail!("kairo binary in release archive exceeds {MAX_BINARY_BYTES} bytes");
        }
        if binary.is_empty() {
            bail!("release archive contains an empty kairo binary");
        }
        return Ok(binary);
    }

    bail!("release archive does not contain the kairo binary")
}

fn is_kairo_entry(path: &Path) -> bool {
    let mut parts: Vec<&OsStr> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(name) => parts.push(name),
            _ => return false,
        }
    }
    parts.len() == 1 && parts[0] == OsStr::new("kairo")
}

fn replace_binary(exe_path: &Path, binary: &[u8]) -> anyhow::Result<PathBuf> {
    let canonical_exe = fs::canonicalize(exe_path).unwrap_or_else(|_| exe_path.to_path_buf());
    let parent = canonical_exe
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let temp_path = parent.join(format!(".kairo.upgrade.{}.tmp", std::process::id()));

    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o755);
    }

    let write_result = (|| -> anyhow::Result<()> {
        let mut file = options
            .open(&temp_path)
            .context("create the upgrade temporary file")?;
        file.write_all(binary).context("write the upgrade binary")?;
        file.sync_all().context("sync the upgrade binary")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o755))
                .context("make the upgrade binary executable")?;
        }
        Ok(())
    })();

    if let Err(error) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }

    if let Err(error) = fs::rename(&temp_path, &canonical_exe) {
        let _ = fs::remove_file(&temp_path);
        return Err(error).context("replace the kairo binary");
    }

    Ok(canonical_exe)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use flate2::write::GzEncoder;
    use flate2::Compression;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn release_archive(binary: &[u8]) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        let mut header = tar::Header::new_gnu();
        header.set_size(binary.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        builder
            .append_data(&mut header, "kairo", binary)
            .expect("append kairo entry");
        let encoder = builder.into_inner().expect("finish tar");
        encoder.finish().expect("finish gzip")
    }

    async fn start_mock_server(
        routes: HashMap<String, Vec<u8>>,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server bind");
        let address = listener.local_addr().expect("local address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let routes = Arc::new(routes);

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = Vec::new();
                let mut chunk = [0u8; 4096];
                while let Ok(read) = stream.read(&mut chunk).await {
                    if read == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                    if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }

                let request = String::from_utf8_lossy(&buffer);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/")
                    .to_string();
                recorded.lock().expect("record request").push(path.clone());

                let body = routes.get(&path).cloned();
                let response = match body {
                    Some(body) => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .into_bytes()
                    .into_iter()
                    .chain(body)
                    .collect::<Vec<_>>(),
                    None => {
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec()
                    }
                };
                let _ = stream.write_all(&response).await;
                let _ = stream.shutdown().await;
            }
        });

        (format!("http://{address}"), requests)
    }

    fn checksums_for(asset: &str, archive: &[u8]) -> Vec<u8> {
        format!("{}  {asset}\n", sha256_hex(archive)).into_bytes()
    }

    #[tokio::test]
    async fn check_only_reports_an_update_without_touching_the_binary() {
        let mut routes = HashMap::new();
        routes.insert("/latest".to_string(), br#"{"tag_name":"v9.9.9"}"#.to_vec());
        let (base, requests) = start_mock_server(routes).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let exe = dir.path().join("kairo");
        fs::write(&exe, b"old binary").expect("write old binary");

        let replaced = run_upgrade_with_endpoints(
            true,
            None,
            &format!("{base}/latest"),
            &base,
            exe.clone(),
            "0.1.0",
            "test-target",
        )
        .await
        .expect("check upgrade");

        assert!(replaced.is_none());
        assert_eq!(fs::read(&exe).expect("read old binary"), b"old binary");
        assert_eq!(
            *requests.lock().expect("requests"),
            vec!["/latest".to_string()]
        );
    }

    #[tokio::test]
    async fn already_up_to_date_skips_the_archive_download() {
        let mut routes = HashMap::new();
        routes.insert("/latest".to_string(), br#"{"tag_name":"v0.1.0"}"#.to_vec());
        let (base, requests) = start_mock_server(routes).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let exe = dir.path().join("kairo");
        fs::write(&exe, b"old binary").expect("write old binary");

        let replaced = run_upgrade_with_endpoints(
            false,
            None,
            &format!("{base}/latest"),
            &base,
            exe.clone(),
            "0.1.0",
            "test-target",
        )
        .await
        .expect("up-to-date upgrade");

        assert!(replaced.is_none());
        assert_eq!(fs::read(&exe).expect("read old binary"), b"old binary");
        assert_eq!(
            *requests.lock().expect("requests"),
            vec!["/latest".to_string()]
        );
    }

    #[tokio::test]
    async fn full_upgrade_validates_the_checksum_and_replaces_the_binary() {
        let asset = "kairo-v9.9.9-test-target.tar.gz";
        let archive = release_archive(b"new binary");
        let mut routes = HashMap::new();
        routes.insert(
            "/v9.9.9/checksums.txt".to_string(),
            checksums_for(asset, &archive),
        );
        routes.insert(format!("/v9.9.9/{asset}"), archive);
        let (base, _requests) = start_mock_server(routes).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let exe = dir.path().join("kairo");
        fs::write(&exe, b"old binary").expect("write old binary");
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o644))
            .expect("make old binary non-executable");

        let replaced = run_upgrade_with_endpoints(
            false,
            Some("v9.9.9".to_string()),
            &format!("{base}/latest"),
            &base,
            exe.clone(),
            "0.1.0",
            "test-target",
        )
        .await
        .expect("full upgrade");

        assert_eq!(
            replaced,
            Some(exe.canonicalize().expect("canonical upgraded binary"))
        );
        assert_eq!(fs::read(&exe).expect("read new binary"), b"new binary");
        assert_eq!(
            fs::metadata(&exe)
                .expect("new binary metadata")
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
        assert!(!fs::read_dir(dir.path())
            .expect("read temp directory")
            .filter_map(Result::ok)
            .any(|entry| entry
                .file_name()
                .to_string_lossy()
                .starts_with(".kairo.upgrade.")));
    }

    #[tokio::test]
    async fn a_tampered_checksum_does_not_replace_the_binary() {
        let asset = "kairo-v9.9.9-test-target.tar.gz";
        let archive = release_archive(b"new binary");
        let mut routes = HashMap::new();
        routes.insert(
            "/v9.9.9/checksums.txt".to_string(),
            format!("{}  {asset}\n", "0".repeat(64)).into_bytes(),
        );
        routes.insert(format!("/v9.9.9/{asset}"), archive);
        let (base, _requests) = start_mock_server(routes).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let exe = dir.path().join("kairo");
        fs::write(&exe, b"old binary").expect("write old binary");

        let error = run_upgrade_with_endpoints(
            false,
            Some("v9.9.9".to_string()),
            &format!("{base}/latest"),
            &base,
            exe.clone(),
            "0.1.0",
            "test-target",
        )
        .await
        .expect_err("tampered checksum should fail");

        assert!(
            format!("{error:#}").contains("checksum mismatch"),
            "error: {error:#}"
        );
        assert_eq!(fs::read(&exe).expect("read old binary"), b"old binary");
    }

    #[test]
    fn invalid_release_tags_are_rejected() {
        for invalid in ["../evil", "v1/2", "..", "v", "", "a b"] {
            assert!(
                normalize_version_tag(invalid).is_err(),
                "{invalid} should be rejected"
            );
        }
        assert_eq!(
            normalize_version_tag("0.1.0").expect("plain version"),
            "v0.1.0"
        );
        assert_eq!(
            normalize_version_tag("v1.2.3").expect("tagged version"),
            "v1.2.3"
        );
    }

    #[test]
    fn semver_comparison_avoids_downgrades() {
        assert!(is_newer_version("0.1.0", "v0.2.0"));
        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(!is_newer_version("0.1.0", "v0.1.0"));
        assert!(!is_newer_version("0.2.0", "v0.1.0"));
    }

    #[test]
    fn extract_rejects_oversized_kairo_header() {
        use flate2::write::GzEncoder;
        use flate2::Compression;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut header = tar::Header::new_gnu();
        header.set_path("kairo").expect("path");
        header.set_size(MAX_BINARY_BYTES + 1);
        header.set_mode(0o755);
        header.set_cksum();
        encoder.write_all(header.as_bytes()).expect("write header");
        encoder
            .write_all(&[0u8; 1024])
            .expect("write trailing blocks");
        let archive = encoder.finish().expect("finish gzip");

        let error = extract_kairo(&archive).expect_err("oversized entry must fail");
        assert!(format!("{error:#}").contains("exceeds"), "error: {error:#}");
    }
}
