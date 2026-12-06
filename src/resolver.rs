use crate::{extension_manager::Definition, models::Server, network};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;
use std::{collections::BTreeMap, process::Stdio, time::Duration};

#[derive(Clone, Debug)]
pub enum MediaKind {
    Direct,
    Hls,
}
#[derive(Clone, Debug)]
pub struct Media {
    pub url: String,
    pub referer: String,
    pub headers: BTreeMap<String, String>,
    pub kind: MediaKind,
}
pub fn installed(name: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|p| {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(p.join(name))
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
    })
}
pub async fn resolve(
    client: &reqwest::Client,
    d: &Definition,
    server: &Server,
    referer: &str,
) -> Result<Media> {
    let url = network::web_url(&server.url)?;
    let mut media = Media {
        url: url.to_string(),
        referer: referer.into(),
        headers: BTreeMap::new(),
        kind: MediaKind::Direct,
    };
    for rule in &d.resolvers {
        if url.host_str() != Some(rule.host.as_str()) {
            continue;
        }
        let re = regex::Regex::new(&rule.path_pattern)?;
        if !re.is_match(url.path()) {
            continue;
        }
        let mut target = url.clone();
        target.set_path(&re.replace(url.path(), rule.replacement.as_str()));
        // Signed HLS links may carry essential query parameters.
        target.set_fragment(None);
        media.url = target.to_string();
        media.referer = url.to_string();
        if rule.kind == "hls" {
            let data = network::bytes(client, &media.url, &media.referer, 1024 * 1024).await?;
            ensure!(
                String::from_utf8_lossy(&data)
                    .trim_start_matches('\u{feff}')
                    .trim_start()
                    .starts_with("#EXTM3U"),
                "El servidor no entregó un vídeo disponible"
            );
            media.kind = MediaKind::Hls;
        }
        return Ok(media);
    }
    let path = url.path().to_ascii_lowercase();
    if path.ends_with(".m3u8") {
        media.kind = MediaKind::Hls;
        return Ok(media);
    }
    if [".mp4", ".mkv", ".webm", ".m4v"]
        .iter()
        .any(|ext| path.ends_with(ext))
    {
        return Ok(media);
    }
    // VOE uses data-only encodings, not a stable yt-dlp extractor.
    if server.server.to_ascii_lowercase().contains("voe") {
        if let Ok((link, page)) = resolve_voe(client, &server.url, referer).await {
            media.url = link;
            media.referer = page;
            if media.url.to_ascii_lowercase().contains(".m3u8") { media.kind = MediaKind::Hls; }
            return Ok(media);
        }
    }
    ensure!(
        installed("yt-dlp"),
        "Este servidor necesita yt-dlp. Instálalo o elige otro servidor"
    );
    // No shell and no remote code, config files, playlists or credentials.
    let mut cmd = tokio::process::Command::new("yt-dlp");
    cmd.args([
        "--ignore-config",
        "--no-playlist",
        "--no-warnings",
        "--no-call-home",
        "--socket-timeout",
        "20",
        "-f",
        "best",
        "--dump-single-json",
        "--referer",
        referer,
        "--user-agent",
        network::USER_AGENT,
        "--",
        &server.url,
    ])
    .stdin(Stdio::null())
    .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(75), cmd.output())
        .await
        .context("El servidor tardó demasiado en responder")??;
    ensure!(
        output.status.success(),
        "No se pudo resolver este servidor; prueba con otro o actualiza yt-dlp"
    );
    ensure!(
        output.stdout.len() < 4 * 1024 * 1024,
        "Respuesta de servidor demasiado grande"
    );
    let data: Value = serde_json::from_slice(&output.stdout)?;
    let Some(link) = data["url"].as_str() else {
        bail!("Este servidor no ofrece un formato de vídeo compatible");
    };
    network::web_url(link)?;
    media.url = link.into();
    if let Some(headers) = data["http_headers"].as_object() {
        for (key, value) in headers {
            let Some(value) = value.as_str() else {
                continue;
            };
            reqwest::header::HeaderName::from_bytes(key.as_bytes())?;
            reqwest::header::HeaderValue::from_str(value)?;
            if key.eq_ignore_ascii_case("referer") {
                media.referer = value.into();
            } else {
                media.headers.insert(key.clone(), value.into());
            }
        }
    }
    let protocol = data["protocol"].as_str().unwrap_or("");
    if protocol.contains("m3u8") || link.contains(".m3u8") {
        media.kind = MediaKind::Hls;
    }
    Ok(media)
}

/// VOE's data-only format, adapted from MoonGetter (MIT); see THIRD_PARTY_NOTICES.md.
fn voe_source(html: &str) -> Option<String> {
    let doc = scraper::Html::parse_document(html);
    let selector = scraper::Selector::parse("script[type='application/json']").ok()?;
    for script in doc.select(&selector) {
        let text = script.text().collect::<String>();
        let Ok(serde_json::Value::Array(values)) = serde_json::from_str(&text) else { continue };
        for value in values {
            let Some(encoded) = value.as_str() else { continue };
            if let Some(link) = decode_voe(encoded).and_then(|v| media_link(&v)) { return Some(link); }
        }
    }
    let re = regex::Regex::new(r#"['"]hls['"]\s*:\s*['"]([^'"]+)['"]"#).ok()?;
    let raw = re.captures(html)?.get(1)?.as_str();
    media_link(raw).or_else(|| {
        let bytes = STANDARD.decode(raw).ok()?;
        media_link(std::str::from_utf8(&bytes).ok()?)
    })
}
fn decode_voe(input: &str) -> Option<String> {
    let rotated: String = input.chars().map(|c| match c {
        'a'..='z' => (b'a' + (c as u8 - b'a' + 13) % 26) as char,
        'A'..='Z' => (b'A' + (c as u8 - b'A' + 13) % 26) as char,
        _ => c,
    }).collect();
    let mut cleaned = rotated;
    for token in ["@$", "^^", "~@", "%?", "*~", "!!", "#&", "_"] { cleaned = cleaned.replace(token, ""); }
    let bytes = STANDARD.decode(cleaned).ok()?;
    let shifted: Vec<u8> = bytes.into_iter().rev().map(|b| b.wrapping_sub(3)).collect();
    let json = STANDARD.decode(shifted).ok()?;
    let data: Value = serde_json::from_slice(&json).ok()?;
    data["source"].as_str().map(str::to_owned)
}
fn media_link(s: &str) -> Option<String> {
    let url = network::web_url(s).ok()?;
    let path = url.path().to_ascii_lowercase();
    if url.host_str()?.eq_ignore_ascii_case("test-videos.co.uk") || !(path.ends_with(".m3u8") || path.ends_with(".mp4")) { return None; }
    Some(url.to_string())
}
async fn resolve_voe(client: &reqwest::Client, source: &str, referer: &str) -> Result<(String, String)> {
    let mut current = network::web_url(source)?;
    let redirect = regex::Regex::new(r#"window\.location(?:\.href)?\s*=\s*['"]([^'"]+)['"]"#)?;
    for _ in 0..4 {
        let html = network::text(client, current.as_str(), referer).await?;
        if let Some(link) = voe_source(&html) { return Ok((link, current.to_string())); }
        let next = redirect.captures(&html).and_then(|c| c.get(1)).context("VOE no proporcionó vídeo")?;
        let next = current.join(next.as_str())?;
        network::web_url(next.as_str())?;
        current = next;
    }
    bail!("Demasiadas redirecciones de VOE")
}
#[cfg(test)]
mod voe_tests {
    use super::*;
    #[test]
    fn decodes_voe_json_configuration() {
        let encoded = "DROH^^nJkp^^J117^^KSqy^^rJf1^^MQqW^^sJH4^^GHMZ^^BHkJ^^KJ48^^AIkc^^JHcy^^p11j^^GTc6^^oRk9^^GSqD^^CSOk^^GJ97^^FzM3^^FHcb^^omEU^^MmWd^^I2q9^^Z3OC^^sSyX^^M31W^^JzI5^^KSgq^^r1kK^^MKye^^AJD3^^FK1y^^BQk8^^KUqZ^^sJM2^^nmIC^^omun^^MUR4^^Jy15^^ZmIy^^oGuJ^^KKMS^^J2Ie^^n1gq^^rQqX^^KJ08^^sR85^^HRgz^^Z1IY^^MTkR^^oSWf^^JQIp^^sSx2^^MK1A^^sTt=";
        let html = format!("<script type='application/json'>[\"{encoded}\"]</script>");
        assert_eq!(voe_source(&html).as_deref(), Some("https://cdn.example.com/engine/hls2-c/yo1xkhom61ev/master.m3u8?t=example&s=123"));
    }
    #[test]
    fn legacy_and_invalid_voe_sources() {
        assert_eq!(voe_source(r#"var sources = {'hls':'aHR0cHM6Ly9jZG4uZXhhbXBsZS5jb20vbWFzdGVyLm0zdTg='};"#).as_deref(), Some("https://cdn.example.com/master.m3u8"));
        assert!(voe_source(r#"<script type='application/json'>["invalid"]</script>"#).is_none());
        assert!(media_link("https://test-videos.co.uk/placeholder.mp4").is_none());
    }
}
