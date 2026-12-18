use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateInfo {
    pub current_version: String,
    pub latest_version: String,
    pub has_update: bool,
    pub release_url: String,
    pub download_url: Option<String>,
    pub release_notes: String,
    pub published_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GitHubRelease {
    tag_name: String,
    html_url: String,
    body: Option<String>,
    published_at: Option<String>,
    assets: Option<Vec<GitHubAsset>>,
}

#[derive(Debug, Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
}

fn parse_semver_tuple(v: &str) -> (u64, u64, u64) {
    let trimmed = v.trim().trim_start_matches(['v', 'V']);
    let core = trimmed
        .split(['-', '+'])
        .next()
        .unwrap_or("")
        .trim();
    let mut parts = core.split('.');
    let major = parts.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let minor = parts.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let patch = parts.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    (major, minor, patch)
}

pub fn is_newer_version(current: &str, latest: &str) -> bool {
    parse_semver_tuple(latest) > parse_semver_tuple(current)
}

fn normalize_github_repo(repo: &str) -> Result<String> {
    let mut s = repo.trim().trim_end_matches('/').to_string();
    if s.is_empty() {
        return Err(anyhow!(
            "GitHub repository is not configured (enter owner/repo in Options)."
        ));
    }
    if let Some(rest) = s
        .strip_prefix("https://github.com/")
        .or_else(|| s.strip_prefix("http://github.com/"))
        .or_else(|| s.strip_prefix("github.com/"))
    {
        s = rest.to_string();
    }
    if let Some(stripped) = s.strip_suffix(".git") {
        s = stripped.to_string();
    }
    let parts: Vec<&str> = s.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() != 2 {
        return Err(anyhow!(
            "Invalid GitHub repository '{repo}'. Expected format: owner/repo"
        ));
    }
    Ok(format!("{}/{}", parts[0], parts[1]))
}

pub fn parse_github_release(current_version: &str, json_bytes: &[u8]) -> Result<UpdateInfo> {
    let release: GitHubRelease =
        serde_json::from_slice(json_bytes).context("Failed to parse GitHub release JSON")?;
    let latest_version = release
        .tag_name
        .trim()
        .trim_start_matches(['v', 'V'])
        .to_string();
    let has_update = is_newer_version(current_version, &latest_version);

    let assets = release.assets.unwrap_or_default();
    let download_url = assets
        .iter()
        .find(|a| {
            let low = a.name.to_ascii_lowercase();
            low.ends_with(".exe") && low.contains("setup")
        })
        .or_else(|| {
            assets
                .iter()
                .find(|a| a.name.to_ascii_lowercase().ends_with(".exe"))
        })
        .or_else(|| {
            assets
                .iter()
                .find(|a| a.name.to_ascii_lowercase().ends_with(".msi"))
        })
        .map(|a| a.browser_download_url.clone());

    Ok(UpdateInfo {
        current_version: current_version.trim_start_matches(['v', 'V']).to_string(),
        latest_version,
        has_update,
        release_url: release.html_url,
        download_url,
        release_notes: release.body.unwrap_or_default(),
        published_at: release.published_at,
    })
}

pub async fn check_github_update(repo: &str, current_version: &str) -> Result<UpdateInfo> {
    let owner_repo = normalize_github_repo(repo)?;
    let url = format!("https://api.github.com/repos/{owner_repo}/releases/latest");

    let client = reqwest::Client::builder()
        .user_agent(format!("OpenIDM/{current_version}"))
        .timeout(Duration::from_secs(10))
        .build()?;

    let resp = client
        .get(&url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .context("Failed to reach GitHub Releases API")?;

    if resp.status().as_u16() == 404 {
        return Ok(UpdateInfo {
            current_version: current_version.trim_start_matches(['v', 'V']).to_string(),
            latest_version: current_version.trim_start_matches(['v', 'V']).to_string(),
            has_update: false,
            release_url: format!("https://github.com/{owner_repo}/releases"),
            download_url: None,
            release_notes: String::new(),
            published_at: None,
        });
    }

    let resp = resp.error_for_status()?;
    let bytes = resp.bytes().await?;
    parse_github_release(current_version, &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_newer_version() {
        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("0.1.9", "1.0.0"));
        assert!(!is_newer_version("0.1.0", "v0.1.0"));
        assert!(!is_newer_version("0.2.0", "0.1.9"));
        assert!(is_newer_version("0.1.0", "v0.2.0-beta.1"));
    }

    #[test]
    fn test_parse_github_release() {
        let json = br###"{
            "tag_name": "v0.2.0",
            "html_url": "https://github.com/user/OpenIDM/releases/tag/v0.2.0",
            "body": "## What's New\n- Fast 16-thread downloads",
            "published_at": "2026-12-18T12:00:00Z",
            "assets": [
                {
                    "name": "OpenIDM_0.2.0_x64_en-US.msi",
                    "browser_download_url": "https://github.com/user/OpenIDM/releases/download/v0.2.0/OpenIDM_0.2.0_x64_en-US.msi"
                },
                {
                    "name": "OpenIDM_0.2.0_x64-setup.exe",
                    "browser_download_url": "https://github.com/user/OpenIDM/releases/download/v0.2.0/OpenIDM_0.2.0_x64-setup.exe"
                }
            ]
        }"###;
        let info = parse_github_release("0.1.0", json).unwrap();
        assert_eq!(info.current_version, "0.1.0");
        assert_eq!(info.latest_version, "0.2.0");
        assert!(info.has_update);
        assert_eq!(
            info.download_url.as_deref(),
            Some("https://github.com/user/OpenIDM/releases/download/v0.2.0/OpenIDM_0.2.0_x64-setup.exe")
        );
        assert!(info.release_notes.contains("Fast 16-thread downloads"));
    }
}
