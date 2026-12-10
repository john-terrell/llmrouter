//! Least-busy OpenAI-compatible router for a fleet of inference engines.
//!
//! std-only on purpose: no dependencies, so the deploy image is just
//! `rustc -O` over this file (see Dockerfile) and `cargo`/`nix build` are
//! equally trivial. Deployed one instance per engine host; a floating VIP
//! (e.g. keepalived) typically fronts the hosts so clients point at one
//! address. Everything deployment-specific comes from the environment.
//!
//! Routing: every healthy upstream carries the same model(s), so the only
//! decision is load - fewest in-flight requests wins. Health comes from a
//! 5 s /health poller plus immediate demotion on a connect or first-response
//! failure. Responses pass through with their framing intact (chunked SSE
//! stays chunked); a request is retried on another upstream only if nothing
//! has been sent to the client yet.
//!
//! Env:
//!   STRATA_API_KEY    required client key AND the key used toward upstreams
//!   ROUTER_UPSTREAMS  comma-separated base URLs, e.g.
//!                     http://engine-a:8080,http://engine-b:8080
//!   ROUTER_PORT       listen port (default 8180)

use std::env;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const READ_TIMEOUT: Duration = Duration::from_secs(600); // generation can be slow
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const PROBE_TIMEOUT: Duration = Duration::from_secs(6); // a busy engine can be slow to /health
const HEALTH_INTERVAL: Duration = Duration::from_secs(5);
const COPY_BUF: usize = 65536;

struct Upstream {
    host: String,
    port: u16,
    inflight: usize,
    healthy: bool,
    probe_fails: usize, // consecutive failed probes; demote only after two
}

type Shared = Arc<Mutex<Vec<Upstream>>>;

fn main() {
    let api_key = env::var("STRATA_API_KEY").expect("STRATA_API_KEY is required");
    let port: u16 = env::var("ROUTER_PORT")
        .map(|v| v.parse().expect("ROUTER_PORT must be a number"))
        .unwrap_or(8180);
    let upstreams = parse_upstreams(&env::var("ROUTER_UPSTREAMS").expect("ROUTER_UPSTREAMS is required"));
    if upstreams.is_empty() {
        panic!("ROUTER_UPSTREAMS parsed to zero entries");
    }
    let shared: Shared = Arc::new(Mutex::new(upstreams));

    let probe_shared = Arc::clone(&shared);
    thread::spawn(move || loop {
        let targets: Vec<(usize, String, u16)> = {
            let ups = probe_shared.lock().unwrap();
            ups.iter().enumerate().map(|(i, u)| (i, u.host.clone(), u.port)).collect()
        };
        for (i, host, p) in targets {
            let healthy_now = match http_get(&host, p, "/health", None, PROBE_TIMEOUT) {
                Ok((status, _)) => status == 200,
                Err(_) => false,
            };
            let mut ups = probe_shared.lock().unwrap();
            let u = &mut ups[i];
            if healthy_now {
                u.healthy = true;
                u.probe_fails = 0;
            } else {
                u.probe_fails += 1;
                if u.probe_fails >= 2 {
                    u.healthy = false;
                }
            }
        }
        thread::sleep(HEALTH_INTERVAL);
    });

    let listener = std::net::TcpListener::bind(("0.0.0.0", port)).expect("bind failed");
    eprintln!("llmrouter listening on 0.0.0.0:{port}, upstreams: {}", env::var("ROUTER_UPSTREAMS").unwrap());
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let shared = Arc::clone(&shared);
                let api_key = api_key.clone();
                thread::spawn(move || {
                    if let Err(err) = handle(stream, shared, api_key) {
                        eprintln!("connection ended: {err}");
                    }
                });
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
}

fn parse_upstreams(raw: &str) -> Vec<Upstream> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|entry| {
            let authority = entry.trim_start_matches("http://").trim_end_matches('/');
            let (host, port) = match authority.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), p.parse().expect("bad upstream port")),
                None => (authority.to_string(), 80),
            };
            Upstream { host, port, inflight: 0, healthy: true, probe_fails: 0 }
        })
        .collect()
}

// ---------- client side ----------

fn handle(mut stream: TcpStream, shared: Shared, api_key: String) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(60)))?;
    let mut reader = BufReader::new(stream.try_clone()?);

    let (request_line, headers) = read_head(&mut reader)?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let pure_path = path.split('?').next().unwrap_or("").to_string();

    let content_length = header(&headers, "content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body)?;
    }

    if method == "GET" && (pure_path == "/health" || pure_path == "/") {
        return health_reply(&mut stream, &shared);
    }
    let authorized = header(&headers, "authorization") == Some(format!("Bearer {api_key}"));
    if !authorized {
        return reply_json(&mut stream, 401, r#"{"error":{"message":"missing or invalid API key","type":"auth_error"}}"#);
    }
    if method == "GET" && pure_path == "/v1/models" {
        return models_reply(&mut stream, &shared, &api_key);
    }
    let content_type = header(&headers, "content-type");
    proxy(&mut stream, &shared, &api_key, &method, &path, content_type.as_deref(), body)
}

fn health_reply(stream: &mut TcpStream, shared: &Shared) -> io::Result<()> {
    let states: Vec<String> = {
        let ups = shared.lock().unwrap();
        ups.iter()
            .map(|u| format!(r#"{{"upstream":"{}:{}","healthy":{},"inflight":{}}}"#, u.host, u.port, u.healthy, u.inflight))
            .collect()
    };
    let any_ok = { shared.lock().unwrap().iter().any(|u| u.healthy) };
    let status = if any_ok { 200 } else { 503 };
    let body = format!(
        r#"{{"status":"{}","upstreams":[{}]}}"#,
        if any_ok { "ok" } else { "no_healthy_upstream" },
        states.join(",")
    );
    reply_json(stream, status, &body)
}

fn models_reply(stream: &mut TcpStream, shared: &Shared, api_key: &str) -> io::Result<()> {
    let targets: Vec<(String, u16)> = {
        let ups = shared.lock().unwrap();
        ups.iter().filter(|u| u.healthy).map(|u| (u.host.clone(), u.port)).collect()
    };
    let mut merged: Vec<String> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for (host, port) in targets {
        match http_get(&host, port, "/v1/models", Some(api_key), Duration::from_secs(10)) {
            Ok((200, body)) => {
                for (id, object) in extract_models(&body) {
                    if !seen.contains(&id) {
                        seen.push(id);
                        merged.push(object);
                    }
                }
            }
            Ok(_) => {}
            Err(_) => shared.lock().unwrap().iter_mut()
                .filter(|u| u.host == host && u.port == port)
                .for_each(|u| u.healthy = false),
        }
    }
    let body = format!(r#"{{"object":"list","data":[{}]}}"#, merged.join(","));
    reply_json(stream, 200, &body)
}

enum ProxyFail {
    Pre,  // nothing sent to the client yet; another upstream is safe
    Post, // a partial response went out; retrying would duplicate output
}

fn proxy(
    stream: &mut TcpStream,
    shared: &Shared,
    api_key: &str,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: Vec<u8>,
) -> io::Result<()> {
    let order: Vec<usize> = {
        let ups = shared.lock().unwrap();
        let mut idx: Vec<usize> = (0..ups.len()).filter(|i| ups[*i].healthy).collect();
        idx.sort_by_key(|i| ups[*i].inflight);
        idx
    };
    for i in order {
        let (host, port) = {
            let ups = shared.lock().unwrap();
            (ups[i].host.clone(), ups[i].port)
        };
        shared.lock().unwrap()[i].inflight += 1;
        let outcome = proxy_one(stream, &host, port, api_key, method, path, content_type, &body);
        let mut ups = shared.lock().unwrap();
        ups[i].inflight -= 1;
        match outcome {
            Ok(()) => return Ok(()),
            Err(ProxyFail::Pre) => {
                ups[i].healthy = false;
                continue;
            }
            Err(ProxyFail::Post) => {
                ups[i].healthy = false;
                return Ok(()); // client already got a truncated stream; nothing better to do
            }
        }
    }
    reply_json(stream, 503, r#"{"error":{"message":"no healthy upstream","type":"upstream_error"}}"#)
}

fn proxy_one(
    stream: &mut TcpStream,
    host: &str,
    port: u16,
    api_key: &str,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> Result<(), ProxyFail> {
    let mut up = connect(host, port).map_err(|_| ProxyFail::Pre)?;
    up.set_read_timeout(Some(READ_TIMEOUT)).map_err(|_| ProxyFail::Pre)?;
    up.set_write_timeout(Some(Duration::from_secs(30))).map_err(|_| ProxyFail::Pre)?;

    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {api_key}\r\n"
    );
    if let Some(ct) = content_type {
        request.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    request.push_str(&format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()));
    up.write_all(request.as_bytes()).map_err(|_| ProxyFail::Pre)?;
    if !body.is_empty() {
        up.write_all(body).map_err(|_| ProxyFail::Pre)?;
    }
    up.flush().map_err(|_| ProxyFail::Pre)?;

    let mut reader = BufReader::new(up.try_clone().map_err(|_| ProxyFail::Pre)?);
    let (status_line, headers) = read_head(&mut reader).map_err(|_| ProxyFail::Pre)?;

    // From here the client is committed: forward status + headers verbatim
    // except per-hop ones, then the body with its framing intact.
    let mut out = format!("{status_line}\r\n");
    for (name, value) in &headers {
        if matches!(name.as_str(), "connection" | "keep-alive") {
            continue;
        }
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    if stream.write_all(out.as_bytes()).is_err() {
        return Err(ProxyFail::Post);
    }

    let chunked = header(&headers, "transfer-encoding").is_some_and(|v| v.to_lowercase().contains("chunked"));
    let length = header(&headers, "content-length").and_then(|v| v.parse::<usize>().ok());
    let copied = if chunked {
        copy_chunked(&mut reader, stream)
    } else if let Some(n) = length {
        copy_exact(&mut reader, stream, n)
    } else {
        copy_until_eof(&mut reader, stream)
    };
    match copied {
        Ok(()) => {
            let _ = stream.flush();
            Ok(())
        }
        Err(_) => Err(ProxyFail::Post),
    }
}

// ---------- shared HTTP bits ----------

fn connect(host: &str, port: u16) -> io::Result<TcpStream> {
    let addrs: Vec<_> = (host, port).to_socket_addrs()?.collect();
    let addr = addrs.into_iter().next().ok_or_else(|| io::Error::new(io::ErrorKind::AddrNotAvailable, "no address"))?;
    TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
}

fn read_head<R: BufRead>(reader: &mut R) -> io::Result<(String, Vec<(String, String)>)> {
    let mut first = String::new();
    reader.read_line(&mut first)?;
    if first.is_empty() {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "empty status/request line"));
    }
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line.is_empty() || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    Ok((first.trim_end().to_string(), headers))
}

fn header(headers: &[(String, String)], name: &str) -> Option<String> {
    headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.clone())
}

fn http_get(host: &str, port: u16, path: &str, api_key: Option<&str>, timeout: Duration) -> io::Result<(u16, String)> {
    let mut conn = connect(host, port)?;
    conn.set_read_timeout(Some(timeout))?;
    let auth = api_key.map(|k| format!("Authorization: Bearer {k}\r\n")).unwrap_or_default();
    conn.write_all(format!("GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n{auth}Connection: close\r\n\r\n").as_bytes())?;
    conn.flush()?;
    let mut reader = BufReader::new(conn);
    let (status_line, headers) = read_head(&mut reader)?;
    let status = status_line.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    let chunked = header(&headers, "transfer-encoding").is_some_and(|v| v.to_lowercase().contains("chunked"));
    let body = if chunked {
        read_chunked(&mut reader)?
    } else if let Some(n) = header(&headers, "content-length").and_then(|v| v.parse::<usize>().ok()) {
        let mut buf = vec![0u8; n];
        reader.read_exact(&mut buf)?;
        buf
    } else {
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf)?;
        buf
    };
    Ok((status, String::from_utf8_lossy(&body).into_owned()))
}

fn read_chunked<R: BufRead>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let size = read_chunk_size(reader)?;
        if size == 0 {
            drain_trailers(reader)?;
            return Ok(out);
        }
        let mut buf = vec![0u8; size];
        reader.read_exact(&mut buf)?;
        out.extend_from_slice(&buf);
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf)?;
    }
}

fn read_chunk_size<R: BufRead>(reader: &mut R) -> io::Result<usize> {
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let hex = line.trim().split(';').next().unwrap_or("0");
    usize::from_str_radix(hex, 16).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn drain_trailers<R: BufRead>(reader: &mut R) -> io::Result<()> {
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line.is_empty() || line == "\r\n" || line == "\n" {
            return Ok(());
        }
    }
}

fn copy_exact<R: Read, W: Write>(reader: &mut R, writer: &mut W, n: usize) -> io::Result<()> {
    let mut buf = vec![0u8; COPY_BUF];
    let mut remaining = n;
    while remaining > 0 {
        let take = remaining.min(buf.len());
        let got = reader.read(&mut buf[..take])?;
        if got == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short body"));
        }
        writer.write_all(&buf[..got])?;
        remaining -= got;
    }
    Ok(())
}

fn copy_until_eof<R: Read, W: Write>(reader: &mut R, writer: &mut W) -> io::Result<()> {
    let mut buf = vec![0u8; COPY_BUF];
    loop {
        let got = reader.read(&mut buf)?;
        if got == 0 {
            return Ok(());
        }
        writer.write_all(&buf[..got])?;
    }
}

/// Re-emits the chunk framing rather than piping raw bytes, so the client
/// sees well-formed chunked encoding even across keep-alive quirks.
fn copy_chunked<R: BufRead, W: Write>(reader: &mut R, writer: &mut W) -> io::Result<()> {
    loop {
        let size = read_chunk_size(reader)?;
        if size == 0 {
            writer.write_all(b"0\r\n")?;
            let mut line = String::new();
            loop {
                reader.read_line(&mut line)?;
                writer.write_all(line.as_bytes())?;
                if line.is_empty() || line == "\r\n" || line == "\n" {
                    return Ok(());
                }
                line.clear();
            }
        }
        write!(writer, "{size:x}\r\n")?;
        copy_exact(reader, writer, size)?;
        writer.write_all(b"\r\n")?;
    }
}

fn reply_json(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        503 => "Service Unavailable",
        _ => "Status",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    stream.flush()
}

/// Pull the model objects out of a /v1/models payload without a JSON crate:
/// balanced-brace scan after `"data":[`, ids by quoted-string scan. The
/// payloads here are engine-generated: flat strings, no escapes in ids.
fn extract_models(body: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let bytes = body.as_bytes();
    let Some(data_at) = body.find("\"data\"") else { return out };
    let Some(bracket) = body[data_at..].find('[') else { return out };
    let mut i = data_at + bracket + 1;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] as char).is_whitespace() || (i < bytes.len() && bytes[i] == b',') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'{' {
            break;
        }
        let start = i;
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escaped = false;
        while i < bytes.len() {
            let c = bytes[i];
            if in_string {
                if escaped {
                    escaped = false;
                } else if c == b'\\' {
                    escaped = true;
                } else if c == b'"' {
                    in_string = false;
                }
            } else {
                match c {
                    b'"' => in_string = true,
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            i += 1;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            i += 1;
        }
        if depth != 0 {
            break;
        }
        let object = &body[start..i];
        if let Some(id) = extract_id(object) {
            out.push((id, object.to_string()));
        }
    }
    out
}

fn extract_id(object: &str) -> Option<String> {
    let at = object.find("\"id\"")?;
    let colon = object[at..].find(':')? + at;
    let quote = object[colon..].find('"')? + colon;
    let mut end = quote + 1;
    let bytes = object.as_bytes();
    while end < bytes.len() {
        if bytes[end] == b'\\' {
            end += 2;
            continue;
        }
        if bytes[end] == b'"' {
            return Some(object[quote + 1..end].to_string());
        }
        end += 1;
    }
    None
}
