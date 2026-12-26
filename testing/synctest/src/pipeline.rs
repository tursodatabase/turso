//! Minimal client for the `/v2/pipeline` endpoint of `tursodb --sync-server`. The server
//! runs every request on one connection per database, so a transaction can span steps.

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value as Json, json};
use std::time::Duration;

/// Runs one SQL statement on the server and returns its rows, with the columns of a row
/// joined by `|`.
pub(crate) fn execute(port: u16, sql: &str, timeout: Duration) -> Result<Vec<String>> {
    let body = json!({ "requests": [{ "type": "execute", "stmt": { "sql": sql } }] }).to_string();
    let headers = [("Content-Type".to_string(), "application/json".to_string())];
    let response = crate::http::request(
        port,
        "POST",
        "/v2/pipeline",
        &headers,
        body.as_bytes(),
        timeout,
    )?;
    let text = String::from_utf8_lossy(&response.body);
    if response.status != 200 {
        bail!("HTTP status {}: {text}", response.status);
    }
    let response = text.into_owned();
    let response: Json = serde_json::from_str(&response)
        .with_context(|| format!("invalid pipeline response: {response}"))?;
    let result = &response["results"][0];
    match result["type"].as_str() {
        Some("ok") => {}
        Some("error") => bail!(
            "{}",
            result["error"]["message"]
                .as_str()
                .unwrap_or("unknown error")
        ),
        _ => bail!("unexpected pipeline response: {response}"),
    }
    let rows = result["response"]["result"]["rows"]
        .as_array()
        .ok_or_else(|| anyhow!("pipeline response has no rows: {response}"))?;
    rows.iter()
        .map(|row| {
            let values = row
                .as_array()
                .ok_or_else(|| anyhow!("row is not an array: {row}"))?
                .iter()
                .map(format_value)
                .collect::<Result<Vec<_>>>()?;
            Ok(values.join("|"))
        })
        .collect()
}

fn format_value(value: &Json) -> Result<String> {
    Ok(match value["type"].as_str() {
        Some("null") => String::new(),
        Some("integer") | Some("text") => value["value"]
            .as_str()
            .ok_or_else(|| anyhow!("bad value: {value}"))?
            .to_string(),
        Some("float") => crate::runner::format_real(
            value["value"]
                .as_f64()
                .ok_or_else(|| anyhow!("bad value: {value}"))?,
        ),
        Some("blob") => {
            let bytes = decode_base64(value["base64"].as_str().unwrap_or_default())?;
            String::from_utf8_lossy(&bytes).into_owned()
        }
        _ => bail!("unknown value: {value}"),
    })
}

pub(crate) fn decode_base64(text: &str) -> Result<Vec<u8>> {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let (mut buffer, mut bits) = (0u32, 0);
    for byte in text.bytes().filter(|b| *b != b'=') {
        let digit = ALPHABET
            .iter()
            .position(|c| *c == byte)
            .ok_or_else(|| anyhow!("invalid base64: {text}"))?;
        buffer = (buffer << 6) | digit as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn decodes_base64() {
        assert_eq!(super::decode_base64("aGVsbG8=").unwrap(), b"hello");
        assert_eq!(super::decode_base64("").unwrap(), b"");
    }
}
