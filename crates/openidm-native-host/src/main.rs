use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

const IPC_ADDR: &str = "127.0.0.1:47391";

#[derive(Debug, Deserialize, Serialize)]
struct NativeRequest {
    action: String,
    url: Option<String>,
    filename: Option<String>,
    referrer: Option<String>,
}

#[derive(Debug, Serialize)]
struct NativeResponse {
    ok: bool,
    message: String,
}

fn read_native_message() -> io::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match io::stdin().read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > 10 * 1024 * 1024 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "Message too large"));
    }
    let mut buf = vec![0u8; len];
    io::stdin().read_exact(&mut buf)?;
    Ok(Some(buf))
}

fn write_native_message(resp: &NativeResponse) -> io::Result<()> {
    let json = serde_json::to_vec(resp).unwrap_or_default();
    let len = (json.len() as u32).to_le_bytes();
    let mut stdout = io::stdout();
    stdout.write_all(&len)?;
    stdout.write_all(&json)?;
    stdout.flush()
}

fn forward_to_openidm(payload: &[u8]) -> Result<(), String> {
    let addr = IPC_ADDR.parse().map_err(|e| format!("{e}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|e| format!("OpenIDM app is not running ({e})"))?;
    stream.write_all(payload).map_err(|e| e.to_string())?;
    stream.write_all(b"\n").map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;
    Ok(())
}

fn main() {
    while let Ok(Some(raw)) = read_native_message() {
        let resp = match serde_json::from_slice::<NativeRequest>(&raw) {
            Ok(req) => {
                if req.action == "ping" {
                    NativeResponse {
                        ok: true,
                        message: "openidm-native-host alive".to_string(),
                    }
                } else {
                    match forward_to_openidm(&raw) {
                        Ok(()) => NativeResponse {
                            ok: true,
                            message: "Sent to OpenIDM".to_string(),
                        },
                        Err(err) => NativeResponse {
                            ok: false,
                            message: err,
                        },
                    }
                }
            }
            Err(e) => NativeResponse {
                ok: false,
                message: format!("Invalid JSON: {e}"),
            },
        };
        if write_native_message(&resp).is_err() {
            break;
        }
    }
}
