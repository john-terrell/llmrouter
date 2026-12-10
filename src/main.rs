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
//! Ops: a read-only stats dashboard is served at `/` (HTML, no auth, like
//! /health); the same data as JSON at `/api/stats`.
//!
//! Env:
//!   ROUTER_API_KEY    required client key AND the key used toward upstreams
//!   ROUTER_UPSTREAMS  comma-separated base URLs, e.g.
//!                     http://engine-a:8080,http://engine-b:8080
//!   ROUTER_PORT       listen port (default 8180)

use std::env;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const READ_TIMEOUT: Duration = Duration::from_secs(600); // generation can be slow
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const PROBE_TIMEOUT: Duration = Duration::from_secs(6); // a busy engine can be slow to /health
const HEALTH_INTERVAL: Duration = Duration::from_secs(5);
const COPY_BUF: usize = 65536;

struct Upstream {
    host: String,
    port: u16,
    slots: Option<usize>, // configured capacity, if any (ROUTER_UPSTREAMS ?slots=N)
    inflight: usize,
    healthy: bool,
    probe_fails: usize,    // consecutive failed probes; demote only after two
    requests: u64,         // attempts routed here
    errors: u64,           // failed attempts (connect or first-response failures)
    last_probe_ok: bool,
    last_probe_ms: Option<u64>, // None until the first probe completes
}

struct Stats {
    started: Instant,
    requests_total: u64, // client requests routed
    retried_total: u64,  // requests that failed over to another upstream
    errors_total: u64,   // requests that ended in an error response
    upstreams: Vec<Upstream>,
}

type Shared = Arc<Mutex<Stats>>;

fn main() {
    let api_key = env::var("ROUTER_API_KEY").expect("ROUTER_API_KEY is required");
    let port: u16 = env::var("ROUTER_PORT")
        .map(|v| v.parse().expect("ROUTER_PORT must be a number"))
        .unwrap_or(8180);
    let upstreams = parse_upstreams(&env::var("ROUTER_UPSTREAMS").expect("ROUTER_UPSTREAMS is required"));
    if upstreams.is_empty() {
        panic!("ROUTER_UPSTREAMS parsed to zero entries");
    }
    let shared: Shared = Arc::new(Mutex::new(Stats {
        started: Instant::now(),
        requests_total: 0,
        retried_total: 0,
        errors_total: 0,
        upstreams,
    }));

    let probe_shared = Arc::clone(&shared);
    thread::spawn(move || loop {
        let targets: Vec<(usize, String, u16)> = {
            let st = probe_shared.lock().unwrap();
            st.upstreams.iter().enumerate().map(|(i, u)| (i, u.host.clone(), u.port)).collect()
        };
        for (i, host, p) in targets {
            let probed_at = Instant::now();
            let healthy_now = match http_get(&host, p, "/health", None, PROBE_TIMEOUT) {
                Ok((status, _)) => status == 200,
                Err(_) => false,
            };
            let probe_ms = probed_at.elapsed().as_millis() as u64;
            let mut st = probe_shared.lock().unwrap();
            let u = &mut st.upstreams[i];
            u.last_probe_ok = healthy_now;
            u.last_probe_ms = Some(probe_ms);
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
            let (authority, query) = match entry.split_once('?') {
                Some((a, q)) => (a, Some(q)),
                None => (entry, None),
            };
            let authority = authority.trim_start_matches("http://").trim_end_matches('/');
            let (host, port) = match authority.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), p.parse().expect("bad upstream port")),
                None => (authority.to_string(), 80),
            };
            Upstream {
                host,
                port,
                slots: query.and_then(parse_slots),
                inflight: 0,
                healthy: true,
                probe_fails: 0,
                requests: 0,
                errors: 0,
                last_probe_ok: false,
                last_probe_ms: None,
            }
        })
        .collect()
}

/// Optional per-upstream capacity shown on the dashboard: `http://host:port?slots=N`.
fn parse_slots(query: &str) -> Option<usize> {
    query.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        if name.eq_ignore_ascii_case("slots") {
            value.trim().parse().ok()
        } else {
            None
        }
    })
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

    if method == "GET" {
        match pure_path.as_str() {
            "/health" => return health_reply(&mut stream, &shared),
            "/" => return dashboard_reply(&mut stream),
            "/api/stats" => return stats_reply(&mut stream, &shared),
            "/favicon.ico" => return favicon_reply(&mut stream),
            _ => {}
        }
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
        let st = shared.lock().unwrap();
        st.upstreams.iter()
            .map(|u| format!(r#"{{"upstream":"{}:{}","healthy":{},"inflight":{}}}"#, u.host, u.port, u.healthy, u.inflight))
            .collect()
    };
    let any_ok = { shared.lock().unwrap().upstreams.iter().any(|u| u.healthy) };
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
        let st = shared.lock().unwrap();
        st.upstreams.iter().filter(|u| u.healthy).map(|u| (u.host.clone(), u.port)).collect()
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
            Err(_) => shared.lock().unwrap().upstreams.iter_mut()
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
    shared.lock().unwrap().requests_total += 1;
    let order: Vec<usize> = {
        let st = shared.lock().unwrap();
        let mut idx: Vec<usize> = (0..st.upstreams.len()).filter(|i| st.upstreams[*i].healthy).collect();
        idx.sort_by_key(|i| st.upstreams[*i].inflight);
        idx
    };
    for (attempt, i) in order.iter().enumerate() {
        let i = *i;
        let (host, port) = {
            let st = shared.lock().unwrap();
            (st.upstreams[i].host.clone(), st.upstreams[i].port)
        };
        {
            let mut st = shared.lock().unwrap();
            st.upstreams[i].inflight += 1;
            st.upstreams[i].requests += 1;
        }
        let outcome = proxy_one(stream, &host, port, api_key, method, path, content_type, &body);
        let mut st = shared.lock().unwrap();
        st.upstreams[i].inflight -= 1;
        match outcome {
            Ok(()) => return Ok(()),
            Err(ProxyFail::Pre) => {
                st.upstreams[i].errors += 1;
                st.upstreams[i].healthy = false;
                if attempt + 1 < order.len() {
                    st.retried_total += 1;
                }
                continue;
            }
            Err(ProxyFail::Post) => {
                st.upstreams[i].errors += 1;
                st.upstreams[i].healthy = false;
                st.errors_total += 1;
                return Ok(()); // client already got a truncated stream; nothing better to do
            }
        }
    }
    shared.lock().unwrap().errors_total += 1;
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

fn reply(stream: &mut TcpStream, status: u16, content_type: &str, body: &str) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Status",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    stream.flush()
}

fn reply_json(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    reply(stream, status, "application/json", body)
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

// ---------- web dashboard ----------

const FAVICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><rect width="32" height="32" rx="7" fill="#12161f"/><g fill="none" stroke="#5aa2ff" stroke-width="2"><path d="M16 16V7M16 16l8 4.6M16 16l-8 4.6"/></g><circle cx="16" cy="16" r="3.4" fill="#5aa2ff"/><circle cx="16" cy="7" r="2" fill="#5aa2ff"/><circle cx="24" cy="20.6" r="2" fill="#5aa2ff"/><circle cx="8" cy="20.6" r="2" fill="#5aa2ff"/></svg>"##;

const DASHBOARD_HTML: &str = r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark light">
<title>llmrouter — stats</title>
<link rel="icon" type="image/svg+xml" href="/favicon.ico">
<style>
:root{
  color-scheme:dark;
  --bg:#0b0e14;--surface:#12161f;--surface2:#1a2130;--border:#222b3d;
  --fg:#e7eaf2;--muted:#8b94a7;--accent:#5aa2ff;--ok:#3fd08f;--warn:#e8b34b;--err:#f26d6d;
}
@media (prefers-color-scheme:light){
  :root{
    color-scheme:light;
    --bg:#f4f6fb;--surface:#ffffff;--surface2:#edf0f7;--border:#dfe4ef;
    --fg:#1b2434;--muted:#5d6879;--accent:#2f7de1;--ok:#1ea56f;--warn:#b97f16;--err:#d64545;
  }
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);
  font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",sans-serif;
  -webkit-font-smoothing:antialiased}
.wrap{max-width:1060px;margin:0 auto;padding:30px 20px 50px}
header{display:flex;align-items:center;gap:14px;flex-wrap:wrap}
h1{font-size:21px;margin:0;letter-spacing:-.01em}
h1 .dim{color:var(--muted);font-weight:400}
.pill{margin-left:auto;display:flex;align-items:center;gap:7px;background:var(--surface);
  border:1px solid var(--border);border-radius:999px;padding:5px 13px;font-size:13px;color:var(--muted)}
.dot{width:9px;height:9px;border-radius:50%;flex:none}
.dot.ok{background:var(--ok);box-shadow:0 0 7px var(--ok)}
.dot.warn{background:var(--warn);box-shadow:0 0 7px var(--warn)}
.dot.bad{background:var(--err);box-shadow:0 0 7px var(--err)}
.sub{color:var(--muted);font-size:13px;margin:4px 0 22px}
#stale{background:color-mix(in srgb,var(--warn) 14%,transparent);
  border:1px solid color-mix(in srgb,var(--warn) 45%,transparent);
  color:var(--warn);border-radius:10px;padding:8px 13px;font-size:13px;margin-bottom:16px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;margin-bottom:26px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:13px 16px}
.card .k{color:var(--muted);font-size:11.5px;text-transform:uppercase;letter-spacing:.07em}
.card .v{font-size:25px;font-weight:600;font-variant-numeric:tabular-nums;margin-top:3px}
h2{font-size:13px;text-transform:uppercase;letter-spacing:.07em;color:var(--muted);margin:0 0 12px;font-weight:600}
.ups{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:12px}
.up{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px}
.up-head{display:flex;align-items:center;gap:8px;margin-bottom:12px}
.host{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:13.5px;
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.tag{margin-left:auto;font-size:11.5px;border-radius:999px;padding:2px 9px;border:1px solid var(--border);color:var(--muted)}
.tag.ok{color:var(--ok);border-color:color-mix(in srgb,var(--ok) 40%,transparent)}
.tag.bad{color:var(--err);border-color:color-mix(in srgb,var(--err) 40%,transparent)}
.big{display:flex;align-items:baseline;gap:8px}
.big .n{font-size:32px;font-weight:650;font-variant-numeric:tabular-nums;line-height:1}
.big .u{color:var(--muted);font-size:13px}
.bar{height:7px;background:var(--surface2);border-radius:4px;overflow:hidden;margin-top:10px}
.bar i{display:block;height:100%;background:var(--accent);border-radius:4px;transition:width .5s ease}
.bar i.warn{background:var(--warn)}
.bar i.bad{background:var(--err)}
.slots{display:flex;justify-content:space-between;gap:10px;color:var(--muted);font-size:12.5px;
  margin-top:7px;font-variant-numeric:tabular-nums}
.meta{display:flex;gap:14px;flex-wrap:wrap;color:var(--muted);font-size:12.5px;margin-top:13px;
  border-top:1px solid var(--border);padding-top:11px;font-variant-numeric:tabular-nums}
.meta b{color:var(--fg);font-weight:550}
footer{margin-top:26px;color:var(--muted);font-size:12.5px;display:flex;gap:10px;align-items:center;flex-wrap:wrap}
footer a{color:var(--accent);text-decoration:none}
footer a:hover{text-decoration:underline}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>llmrouter <span class="dim">/ stats</span></h1>
    <div class="pill"><span class="dot ok" id="pill-dot"></span><span id="pill-text">connecting…</span></div>
  </header>
  <p class="sub">least-busy OpenAI-compatible router · <span id="uptime">–</span> uptime</p>
  <div id="stale" hidden>lost contact with the router — showing last known data</div>
  <div class="cards">
    <div class="card"><div class="k">Requests</div><div class="v" id="c-requests">–</div></div>
    <div class="card"><div class="k">Active streams</div><div class="v" id="c-streams">–</div></div>
    <div class="card"><div class="k">Failovers</div><div class="v" id="c-retried">–</div></div>
    <div class="card"><div class="k">Errors</div><div class="v" id="c-errors">–</div></div>
  </div>
  <h2>Upstreams</h2>
  <div class="ups" id="ups"></div>
  <footer>
    <span>auto-refresh 2 s · updated <span id="updated">–</span></span>
    <span>·</span>
    <a href="/api/stats">JSON</a>
    <span>·</span>
    <a href="/health">/health</a>
  </footer>
</div>
<script>
const $=id=>document.getElementById(id);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function fmtUptime(s){
  if(s<60)return s+'s';
  if(s<3600)return Math.floor(s/60)+'m '+s%60+'s';
  if(s<86400)return Math.floor(s/3600)+'h '+Math.floor(s%3600/60)+'m';
  return Math.floor(s/86400)+'d '+Math.floor(s%86400/3600)+'h';
}
function render(d){
  $('uptime').textContent=fmtUptime(d.uptime_s);
  $('c-requests').textContent=d.requests_total.toLocaleString();
  $('c-streams').textContent=d.inflight_total;
  $('c-retried').textContent=d.retried_total.toLocaleString();
  $('c-errors').textContent=d.errors_total.toLocaleString();
  const healthy=d.upstreams.filter(u=>u.healthy).length;
  $('pill-dot').className='dot '+(healthy===0?'bad':healthy===d.upstreams.length?'ok':'warn');
  $('pill-text').textContent=healthy+'/'+d.upstreams.length+' upstreams healthy';
  $('ups').innerHTML=d.upstreams.map(u=>{
    const pct=u.slots!=null?Math.min(100,Math.round(u.inflight/u.slots*100)):null;
    const barCls=pct==null?'':pct>=100?'bad':pct>=80?'warn':'';
    const probe=u.last_probe_ms==null?'pending':
      (u.last_probe_ok?'ok '+u.last_probe_ms+' ms':'fail'+(u.probe_fails>1?' ×'+u.probe_fails:''));
    return `<div class="up">
      <div class="up-head"><span class="dot ${u.healthy?'ok':'bad'}"></span>
        <span class="host">${esc(u.host)}:${u.port}</span>
        <span class="tag ${u.healthy?'ok':'bad'}">${u.healthy?'healthy':'unhealthy'}</span></div>
      <div class="big"><span class="n">${u.inflight}</span><span class="u">active stream${u.inflight===1?'':'s'}</span></div>
      ${u.slots!=null
        ?`<div class="bar"><i class="${barCls}" style="width:${pct}%"></i></div>
          <div class="slots"><span>${u.inflight} / ${u.slots} slots</span><span>${Math.max(0,u.slots-u.inflight)} free</span></div>`
        :`<div class="slots"><span>capacity not configured</span><span></span></div>`}
      <div class="meta"><span>req <b>${u.requests}</b></span><span>err <b>${u.errors}</b></span><span>probe <b>${probe}</b></span></div>
    </div>`;
  }).join('');
  $('updated').textContent=new Date().toLocaleTimeString();
}
async function tick(){
  try{
    const r=await fetch('/api/stats',{cache:'no-store'});
    if(!r.ok)throw new Error(r.status);
    render(await r.json());
    $('stale').hidden=true;
  }catch(e){$('stale').hidden=false;}
}
tick();setInterval(tick,2000);
</script>
</body>
</html>"##;

fn dashboard_reply(stream: &mut TcpStream) -> io::Result<()> {
    reply(stream, 200, "text/html; charset=utf-8", DASHBOARD_HTML)
}

fn favicon_reply(stream: &mut TcpStream) -> io::Result<()> {
    reply(stream, 200, "image/svg+xml", FAVICON_SVG)
}

fn stats_reply(stream: &mut TcpStream, shared: &Shared) -> io::Result<()> {
    let body = {
        let st = shared.lock().unwrap();
        let inflight_total: usize = st.upstreams.iter().map(|u| u.inflight).sum();
        let upstreams: Vec<String> = st.upstreams.iter().map(|u| {
            format!(
                r#"{{"host":"{}","port":{},"healthy":{},"inflight":{},"slots":{},"requests":{},"errors":{},"probe_fails":{},"last_probe_ok":{},"last_probe_ms":{}}}"#,
                json_escape(&u.host),
                u.port,
                u.healthy,
                u.inflight,
                match u.slots { Some(n) => n.to_string(), None => "null".to_string() },
                u.requests,
                u.errors,
                u.probe_fails,
                u.last_probe_ok,
                match u.last_probe_ms { Some(ms) => ms.to_string(), None => "null".to_string() }
            )
        }).collect();
        format!(
            r#"{{"uptime_s":{},"requests_total":{},"retried_total":{},"errors_total":{},"inflight_total":{},"upstreams":[{}]}}"#,
            st.started.elapsed().as_secs(),
            st.requests_total,
            st.retried_total,
            st.errors_total,
            inflight_total,
            upstreams.join(",")
        )
    };
    reply(stream, 200, "application/json", &body)
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}
