//! Least-busy OpenAI-compatible router for a fleet of inference engines.
//!
//! std-only on purpose: no dependencies, so the deploy image is just
//! `rustc -O` over this file (see Dockerfile) and `cargo`/`nix build` are
//! equally trivial. Deployed one instance per engine host; a floating VIP
//! (e.g. keepalived) typically fronts the hosts so clients point at one
//! address. Everything deployment-specific comes from the environment.
//!
//! Routing: every healthy upstream carries the same model(s), so the only
//! decisions are capacity and load: upstreams with a free configured slot
//! (`?slots=N`) win, fewest in-flight among them; a fully-held upstream is
//! used only when every healthy upstream is full. Health comes from a
//! 5 s /health poller plus immediate demotion on a connect or first-response
//! failure. Responses pass through with their framing intact (chunked SSE
//! stays chunked); a request is retried on another upstream only if nothing
//! has been sent to the client yet.
//!
//! Ops: a read-only stats dashboard is served at `/` (HTML, no auth, like
//! /health); the same data as JSON at `/api/stats`.
//!
//! Architecture: one thread per connection plus a single health-poller
//! thread. All shared state lives in one `Arc<Mutex<Stats>>`; locks are held
//! only for bookkeeping, never across I/O. The HTTP layer is hand-rolled:
//! `read_head` parses a request head, routing picks an upstream, and
//! `proxy_one` re-sends the request with `Connection: close` and copies the
//! response body with its framing intact.
//!
//! Env:
//!   ROUTER_API_KEY    required client key AND the key used toward upstreams
//!   ROUTER_UPSTREAMS  comma-separated base URLs, e.g.
//!                     http://engine-a:8080,http://engine-b:8080
//!   ROUTER_PORT       listen port (default 8180)
//!   ROUTER_CLIENT_HEADER  header a client may send to name its project
//!                     (default X-Client-Project)
//!   ROUTER_UA_LABELS   comma-separated pattern=label aliases applied to the
//!                     User-Agent when the project header is absent, e.g.
//!                     openai/python=hermes,node=pi
//!   ROUTER_VIP       optional floating VIP address; when set, the dashboard
//!                     shows whether THIS host holds it (active-node badge)

use std::collections::HashMap;
use std::env;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Read timeout for proxied engine responses; generation can run for minutes.
const READ_TIMEOUT: Duration = Duration::from_secs(600); // generation can be slow
/// TCP connect budget for one upstream attempt.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Budget for a single /health probe; a busy engine can be slow to answer.
const PROBE_TIMEOUT: Duration = Duration::from_secs(6); // a busy engine can be slow to /health
/// Sleep between health-poller sweeps.
const HEALTH_INTERVAL: Duration = Duration::from_secs(5);
/// Buffer size for response-body copies.
const COPY_BUF: usize = 65536;

/// One configured engine endpoint. Mutated only while the `Stats` lock is
/// held; read by the poller thread and by every connection thread.
struct Upstream {
    host: String,
    port: u16,
    slots: Option<usize>, // configured capacity, if any (ROUTER_UPSTREAMS ?slots=N)
    /// Per-slot occupancy, index = slot number - 1; `Some((project,
    /// started))` while a routed request holds the slot. Empty when no
    /// capacity is configured, in which case no slot is ever claimed.
    slot_holds: Vec<Option<(String, Instant)>>,
    inflight: usize,
    healthy: bool,
    probe_fails: usize,    // consecutive failed probes; demote only after two
    requests: u64,         // attempts routed here
    errors: u64,           // failed attempts (connect or first-response failures)
    last_probe_ok: bool,
    last_probe_ms: Option<u64>, // None until the first probe completes
}

/// Router-wide counters plus the upstream table: the single shared state.
struct Stats {
    started: Instant,
    requests_total: u64, // client requests routed
    retried_total: u64,  // requests that failed over to another upstream
    errors_total: u64,   // requests that ended in an error response
    upstreams: Vec<Upstream>,
    /// Per-client attribution, keyed by the project label from
    /// ROUTER_CLIENT_HEADER; without it the User-Agent fallback label (see
    /// client_label), or "unknown" when the UA identifies nothing.
    clients: HashMap<String, ClientStats>,
}

/// One client project's counters since router start.
#[derive(Default)]
struct ClientStats {
    requests: u64,
    errors: u64,
    inflight: usize,
    /// Per-upstream breakdown, keyed by upstream index.
    by_upstream: HashMap<usize, ClientUpstream>,
}

/// One client project's counters against one upstream.
#[derive(Default)]
struct ClientUpstream {
    requests: u64,
    errors: u64,
    inflight: usize,
}

impl Stats {
    /// Bookkeeping for one routed attempt: upstream and per-client counters
    /// plus the slot claim. Returns the claimed slot index, or `None` when
    /// the upstream has no configured capacity or every slot is held.
    /// Capacity guides `route_order`, not admission: a request still proxies
    /// onto a full upstream when every healthy upstream is full.
    fn begin_attempt(&mut self, i: usize, client: &str) -> Option<usize> {
        let u = &mut self.upstreams[i];
        u.inflight += 1;
        u.requests += 1;
        let slot = u.slot_holds.iter().position(|h| h.is_none()).map(|idx| {
            u.slot_holds[idx] = Some((client.to_string(), Instant::now()));
            idx
        });
        let c = self.clients.entry(client.to_string()).or_default();
        c.inflight += 1;
        let cu = c.by_upstream.entry(i).or_default();
        cu.requests += 1;
        cu.inflight += 1;
        slot
    }

    /// Release the attempt's slot and decrement its counters; `failed` adds
    /// the error to the upstream and client tallies.
    fn end_attempt(&mut self, i: usize, client: &str, slot: Option<usize>, failed: bool) {
        self.upstreams[i].inflight -= 1;
        if failed {
            self.upstreams[i].errors += 1;
        }
        if let Some(s) = slot {
            self.upstreams[i].slot_holds[s] = None;
        }
        if let Some(c) = self.clients.get_mut(client) {
            c.inflight -= 1;
            if failed {
                c.errors += 1;
            }
            if let Some(cu) = c.by_upstream.get_mut(&i) {
                cu.inflight -= 1;
                if failed {
                    cu.errors += 1;
                }
            }
        }
    }
}

/// Handle to the shared state, cloned into every connection thread and the
/// health poller.
type Shared = Arc<Mutex<Stats>>;

/// Entry point: read env (fail fast on bad config), spawn the health poller,
/// then accept connections and serve each on its own thread.
fn main() {
    let api_key = env::var("ROUTER_API_KEY").expect("ROUTER_API_KEY is required");
    let port: u16 = env::var("ROUTER_PORT")
        .map(|v| v.parse().expect("ROUTER_PORT must be a number"))
        .unwrap_or(8180);
    let upstreams = parse_upstreams(&env::var("ROUTER_UPSTREAMS").expect("ROUTER_UPSTREAMS is required"));
    let client_header = env::var("ROUTER_CLIENT_HEADER").unwrap_or_else(|_| "X-Client-Project".to_string());
    let ua_labels = parse_ua_labels(&env::var("ROUTER_UA_LABELS").unwrap_or_default());
    // Optional floating VIP for the dashboard's active-node badge. A bad
    // address is a config error: fail fast like the other env parsing.
    let vip: Option<Ipv4Addr> = match env::var("ROUTER_VIP") {
        Ok(v) => Some(v.parse::<Ipv4Addr>().unwrap_or_else(|e| panic!("ROUTER_VIP must be an IPv4 address: {}", e))),
        Err(_) => None,
    };
    if upstreams.is_empty() {
        panic!("ROUTER_UPSTREAMS parsed to zero entries");
    }
    let shared: Shared = Arc::new(Mutex::new(Stats {
        started: Instant::now(),
        requests_total: 0,
        retried_total: 0,
        errors_total: 0,
        upstreams,
        clients: HashMap::new(),
    }));

    let probe_shared = Arc::clone(&shared);
    thread::spawn(move || loop {
        // Snapshot the target list under the lock; the probes themselves run
        // outside it so a slow engine never blocks request bookkeeping.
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
                // Two-strike demotion: one slow probe must not flap an
                // upstream out of rotation.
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
                let client_header = client_header.clone();
                let ua_labels = ua_labels.clone();
                thread::spawn(move || {
                    if let Err(err) = handle(stream, shared, api_key, client_header, ua_labels, vip) {
                        eprintln!("connection ended: {err}");
                    }
                });
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
}

/// Parse `ROUTER_UPSTREAMS`: comma-separated `http://host[:port]` entries with
/// an optional `?slots=N` query. The scheme and trailing slashes are stripped,
/// a missing port defaults to 80, and empty entries are ignored. A bad port is
/// a config error: panic at startup rather than fail later per request.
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
            let slots = query.and_then(parse_slots);
            Upstream {
                host,
                port,
                slots,
                slot_holds: vec![None; slots.unwrap_or(0)],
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
/// The name match is case-insensitive; an absent or unparseable value degrades
/// to "no capacity configured" rather than an error.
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

/// Serve one client connection: parse the request head, answer the
/// unauthenticated ops routes, require the Bearer key for everything else,
/// and proxy the rest. Returns only on I/O error; protocol errors are
/// answered with a status, not propagated.
fn handle(mut stream: TcpStream, shared: Shared, api_key: String, client_header: String, ua_labels: Vec<(String, String)>, vip: Option<Ipv4Addr>) -> io::Result<()> {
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
            "/api/stats" => return stats_reply(&mut stream, &shared, vip),
            "/favicon.ico" => return favicon_reply(&mut stream),
            _ => {}
        }
    }
    // The ops routes above are unauthenticated by design; everything else
    // needs the configured key, exact-match Bearer scheme.
    let authorized = header(&headers, "authorization") == Some(format!("Bearer {api_key}"));
    if !authorized {
        return reply_json(&mut stream, 401, r#"{"error":{"message":"missing or invalid API key","type":"auth_error"}}"#);
    }
    if method == "GET" && pure_path == "/v1/models" {
        return models_reply(&mut stream, &shared, &api_key);
    }
    let content_type = header(&headers, "content-type");
    let client = client_label(&headers, &client_header, &ua_labels);
    proxy(&mut stream, &shared, &api_key, &client, &method, &path, content_type.as_deref(), body)
}

/// `GET /health`: liveness for keepalived track scripts and humans. 200 while
/// at least one upstream is healthy, 503 otherwise. Never blocks on upstream
/// I/O - it reports the poller's last known state.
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

/// `GET /v1/models`: aggregate the model list across healthy upstreams,
/// deduplicated by id, first-seen order. An upstream that errors during the
/// fetch is demoted immediately (its list is stale at best).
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

/// Why a proxied attempt failed; decides whether failover is safe.
enum ProxyFail {
    Pre,  // nothing sent to the client yet; another upstream is safe
    Post, // a partial response went out; retrying would duplicate output
}

/// Candidate order for one attempt: healthy upstreams not yet tried, with a
/// free configured slot first (fewest in-flight among them), fully-held
/// upstreams last (fewest in-flight among those). An upstream without
/// configured capacity counts as never full. Stable ties keep config order.
fn route_order(upstreams: &[Upstream], tried: &[usize]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..upstreams.len())
        .filter(|i| upstreams[*i].healthy && !tried.contains(i))
        .collect();
    idx.sort_by_key(|i| {
        let u = &upstreams[*i];
        (u.slots.map_or(false, |n| u.inflight >= n), u.inflight)
    });
    idx
}

/// Route one client request among the healthy upstreams, capacity-aware: a
/// free configured slot wins over raw load, and a fully-held upstream is
/// tried only when every healthy upstream is full. Each attempt picks and
/// claims under one lock hold, so a burst of concurrent requests cannot
/// route from a stale view and pile onto one upstream. Fails over on
/// pre-response errors: the failed upstream is demoted and excluded from
/// later attempts. Updates the router-wide and per-upstream counters.
fn proxy(
    stream: &mut TcpStream,
    shared: &Shared,
    api_key: &str,
    client: &str,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: Vec<u8>,
) -> io::Result<()> {
    {
        let mut st = shared.lock().unwrap();
        st.requests_total += 1;
        st.clients.entry(client.to_string()).or_default().requests += 1;
    }
    let mut tried: Vec<usize> = Vec::new();
    loop {
        let (i, host, port, slot, had_alt) = {
            let mut st = shared.lock().unwrap();
            let order = route_order(&st.upstreams, &tried);
            let Some(&i) = order.first() else { break };
            let (host, port) = (st.upstreams[i].host.clone(), st.upstreams[i].port);
            let slot = st.begin_attempt(i, client);
            (i, host, port, slot, order.len() > 1)
        };
        let outcome = proxy_one(stream, &host, port, api_key, method, path, content_type, &body);
        let mut st = shared.lock().unwrap();
        st.end_attempt(i, client, slot, outcome.is_err());
        match outcome {
            Ok(()) => return Ok(()),
            Err(ProxyFail::Pre) => {
                st.upstreams[i].healthy = false;
                if had_alt {
                    st.retried_total += 1;
                }
                tried.push(i);
            }
            Err(ProxyFail::Post) => {
                st.upstreams[i].healthy = false;
                st.errors_total += 1;
                return Ok(()); // client already got a truncated stream; nothing better to do
            }
        }
    }
    shared.lock().unwrap().errors_total += 1;
    reply_json(stream, 503, r#"{"error":{"message":"no healthy upstream","type":"upstream_error"}}"#)
}

/// One attempt at one upstream: connect, re-send the request with
/// `Connection: close` and the Bearer key, then copy the response head and
/// body back to the client with the body's framing intact (chunked stays
/// chunked). Failures before the first client byte are `Pre` (safe to retry
/// elsewhere); anything after is `Post` (the client already committed).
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

/// Resolve and connect with `CONNECT_TIMEOUT`. Only the first resolved
/// address is tried; a multi-address host that fails on its first address
/// fails the attempt (the poller and failover retry on the next sweep).
fn connect(host: &str, port: u16) -> io::Result<TcpStream> {
    let addrs: Vec<_> = (host, port).to_socket_addrs()?.collect();
    let addr = addrs.into_iter().next().ok_or_else(|| io::Error::new(io::ErrorKind::AddrNotAvailable, "no address"))?;
    TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
}

/// Read a status/request line plus headers up to the blank line. Headers come
/// back in wire order, name and value trimmed; lines without a `:` are
/// skipped. An empty first line is `UnexpectedEof`, not an empty head.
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

/// Case-insensitive header lookup by name.
fn header(headers: &[(String, String)], name: &str) -> Option<String> {
    headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.clone())
}

/// Normalize a client-declared label: control characters stripped, trimmed,
/// capped at 64 chars; empty means "nothing declared".
fn clean_label(raw: &str) -> String {
    raw.chars().filter(|c| !c.is_control()).collect::<String>().trim().chars().take(64).collect()
}

/// Attribution chain for a proxied request: the project header wins; otherwise
/// the User-Agent identifies the client - aliases from ROUTER_UA_LABELS first,
/// then built-in agent markers, then the SDK/runtime family the UA names;
/// otherwise "unknown".
fn client_label(headers: &[(String, String)], header_name: &str, ua_labels: &[(String, String)]) -> String {
    let cleaned = clean_label(&header(headers, header_name).unwrap_or_default());
    if !cleaned.is_empty() {
        return cleaned;
    }
    let ua = header(headers, "user-agent").unwrap_or_default().to_lowercase();
    for (pattern, label) in ua_labels {
        if ua.contains(pattern) {
            return label.clone();
        }
    }
    if ua.contains("hermesagent/") || ua.contains("hermes-agent/") {
        return "hermes".to_string();
    }
    if ua.contains("openai/python/") {
        return "openai-python".to_string();
    }
    if ua == "node" || ua.starts_with("node/") {
        return "node".to_string();
    }
    "unknown".to_string()
}

/// Parse `ROUTER_UA_LABELS`: comma-separated `pattern=label` pairs matched
/// case-insensitively against the lowercased User-Agent. Malformed or empty
/// entries are dropped.
fn parse_ua_labels(spec: &str) -> Vec<(String, String)> {
    spec.split(',')
        .filter_map(|entry| {
            let (pattern, label) = entry.split_once('=')?;
            let pattern = pattern.trim().to_lowercase();
            let label = clean_label(label);
            if pattern.is_empty() || label.is_empty() {
                None
            } else {
                Some((pattern, label))
            }
        })
        .collect()
}

/// Minimal GET used by the health poller and the /v1/models aggregation:
/// connect, send, read the head, then read the body by chunked /
/// content-length / until-EOF. The body is lossy-UTF8; callers only ever
/// parse engine-generated JSON from it.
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

/// Decode a chunked body into one buffer: chunk payloads concatenated, the
/// terminating zero chunk and any trailers consumed.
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

/// Read one chunk-size line as hex; chunk extensions (`;name=value`) are
/// ignored. A malformed size is `InvalidData`.
fn read_chunk_size<R: BufRead>(reader: &mut R) -> io::Result<usize> {
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let hex = line.trim().split(';').next().unwrap_or("0");
    usize::from_str_radix(hex, 16).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Consume lines until the blank line that ends a chunked body.
fn drain_trailers<R: BufRead>(reader: &mut R) -> io::Result<()> {
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line.is_empty() || line == "\r\n" || line == "\n" {
            return Ok(());
        }
    }
}

/// Copy exactly `n` bytes; a short reader is `UnexpectedEof` ("short body")
/// so a truncated upstream response fails the attempt instead of hanging.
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

/// Copy until the reader ends (bodies with neither chunked nor
/// content-length framing).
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
/// Chunk sizes are re-emitted in lowercase hex and trailers are passed
/// through verbatim.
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
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf)?; // the chunk's CRLF terminator, consumed not re-emitted
        writer.write_all(b"\r\n")?;
    }
}

/// Write a complete HTTP/1.1 response: `Content-Length`, `Cache-Control:
/// no-store`, `Connection: close`. Reason phrases cover the statuses this
/// router emits; anything else gets a generic one.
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

/// `reply` with an `application/json` content type.
fn reply_json(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    reply(stream, status, "application/json", body)
}

/// Pull the model objects out of a /v1/models payload without a JSON crate:
/// balanced-brace scan after `"data":[`, ids by quoted-string scan. The
/// payloads here are engine-generated: flat strings, no escapes in ids.
/// Objects without an `"id"` are skipped.
fn extract_models(body: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let bytes = body.as_bytes();
    let Some(data_at) = body.find("\"data\"") else { return out };
    let Some(bracket) = body[data_at..].find('[') else { return out };
    let mut i = data_at + bracket + 1;
    while i < bytes.len() {
        // Skip whitespace and the commas between objects.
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

/// Scan out the `"id"` string value from one model object. A backslash skips
/// the next byte so an escaped quote inside the string does not end it; the
/// raw slice (escapes included) is returned, which is fine for engine ids
/// because they are flat strings. Unterminated string: `None`.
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

/// Inline favicon so the dashboard needs no external assets.
const FAVICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><rect width="32" height="32" rx="7" fill="#12161f"/><g fill="none" stroke="#5aa2ff" stroke-width="2"><path d="M16 16V7M16 16l8 4.6M16 16l-8 4.6"/></g><circle cx="16" cy="16" r="3.4" fill="#5aa2ff"/><circle cx="16" cy="7" r="2" fill="#5aa2ff"/><circle cx="24" cy="20.6" r="2" fill="#5aa2ff"/><circle cx="8" cy="20.6" r="2" fill="#5aa2ff"/></svg>"##;

/// The whole dashboard: self-contained HTML+CSS+JS (no external assets),
/// dark/light aware, polling /api/stats every 2 s and rendering router
/// totals plus one card per upstream (streams, slots, probe latency).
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
.dot.idle{background:var(--muted)}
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
.slotlist{margin-top:10px;border-top:1px solid var(--border);padding-top:9px;display:flex;flex-direction:column;gap:4px}
.slotrow{display:flex;align-items:center;gap:8px;font-size:12.5px;font-variant-numeric:tabular-nums}
.slotrow .no{color:var(--muted);width:44px;flex:none}
.slotrow .who{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.slotrow .age{margin-left:auto;color:var(--muted)}
.slotrow.free .who{color:var(--muted)}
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
    <div class="pill" id="vip-pill" hidden title="this host's hold on the floating VIP"><span class="dot idle" id="vip-dot"></span><span id="vip-text">–</span></div>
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
function slotList(u){
  if(u.slots==null)return '';
  const holds=u.slot_holds||[];
  if(!holds.length)return '';
  let out='<div class="slotlist">';
  for(let n=1;n<=u.slots;n++){
    const h=holds.find(h=>h.slot===n);
    out+=`<div class="slotrow ${h?'':'free'}"><span class="no">slot ${n}</span><span class="who">${h?esc(h.project):'free'}</span>${h?`<span class="age">${fmtUptime(h.seconds)}</span>`:''}</div>`;
  }
  return out+'</div>';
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
  const vp=$('vip-pill');
  if(d.vip_active==null){vp.hidden=true;}
  else{vp.hidden=false;$('vip-dot').className='dot '+(d.vip_active?'ok':'idle');$('vip-text').textContent=d.vip_active?'active node':'standby';}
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
      ${slotList(u)}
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

/// `GET /`: the dashboard HTML.
fn dashboard_reply(stream: &mut TcpStream) -> io::Result<()> {
    reply(stream, 200, "text/html; charset=utf-8", DASHBOARD_HTML)
}

/// `GET /favicon.ico`: the inline SVG icon.
fn favicon_reply(stream: &mut TcpStream) -> io::Result<()> {
    reply(stream, 200, "image/svg+xml", FAVICON_SVG)
}

/// Whether this host currently holds `vip` as a local address: keepalived
/// adds the floating address to the interface while MASTER and removes it
/// on failover, so binding the address (port 0, dropped immediately)
/// succeeds exactly on the active node. The probe needs the router to
/// share the host network namespace; in an isolated netns the address is
/// never local and every host would report standby.
fn holds_vip(vip: Ipv4Addr) -> bool {
    std::net::TcpListener::bind((vip, 0)).is_ok()
}

/// `GET /api/stats`: the dashboard's JSON source - router totals plus one
/// object per upstream (health, inflight, slots, slot holds, counters, last
/// probe) plus one object per client project, plus the `vip_active` flag
/// (true/false, or null when ROUTER_VIP is unset).
/// Built by hand with `json_escape`; the dashboard polls this every 2 s.
fn stats_reply(stream: &mut TcpStream, shared: &Shared, vip: Option<Ipv4Addr>) -> io::Result<()> {
    let body = {
        let st = shared.lock().unwrap();
        let inflight_total: usize = st.upstreams.iter().map(|u| u.inflight).sum();
        let upstreams: Vec<String> = st.upstreams.iter().map(|u| {
            format!(
                r#"{{"host":"{}","port":{},"healthy":{},"inflight":{},"slots":{},"requests":{},"errors":{},"probe_fails":{},"last_probe_ok":{},"last_probe_ms":{},"slot_holds":[{}]}}"#,
                json_escape(&u.host),
                u.port,
                u.healthy,
                u.inflight,
                match u.slots { Some(n) => n.to_string(), None => "null".to_string() },
                u.requests,
                u.errors,
                u.probe_fails,
                u.last_probe_ok,
                match u.last_probe_ms { Some(ms) => ms.to_string(), None => "null".to_string() },
                u.slot_holds.iter().enumerate().filter_map(|(i, h)| h.as_ref().map(|(p, t)| {
                    format!(r#"{{"slot":{},"project":"{}","seconds":{}}}"#, i + 1, json_escape(p), t.elapsed().as_secs())
                })).collect::<Vec<_>>().join(",")
            )
        }).collect();
        let mut clients: Vec<(&String, &ClientStats)> = st.clients.iter().collect();
        clients.sort_by(|a, b| b.1.inflight.cmp(&a.1.inflight).then(b.1.requests.cmp(&a.1.requests)));
        let clients: Vec<String> = clients.into_iter().map(|(name, c)| {
            let mut ups: Vec<(&usize, &ClientUpstream)> = c.by_upstream.iter().collect();
            ups.sort_by_key(|(i, _)| *i);
            let ups: Vec<String> = ups.into_iter().map(|(i, cu)| {
                format!(r#"{{"host":"{}","port":{},"requests":{},"errors":{},"inflight":{}}}"#,
                    json_escape(&st.upstreams[*i].host), st.upstreams[*i].port, cu.requests, cu.errors, cu.inflight)
            }).collect();
            format!(r#"{{"name":"{}","requests":{},"errors":{},"inflight":{},"upstreams":[{}]}}"#,
                json_escape(name), c.requests, c.errors, c.inflight, ups.join(","))
        }).collect();
        format!(
            r#"{{"uptime_s":{},"requests_total":{},"retried_total":{},"errors_total":{},"inflight_total":{},"vip_active":{},"upstreams":[{}],"clients":[{}]}}"#,
            st.started.elapsed().as_secs(),
            st.requests_total,
            st.retried_total,
            st.errors_total,
            inflight_total,
            match vip { Some(v) => holds_vip(v).to_string(), None => "null".to_string() },
            upstreams.join(","),
            clients.join(",")
        )
    };
    reply(stream, 200, "application/json", &body)
}

/// Escape a string for embedding in a JSON string literal (stats_reply builds
/// JSON by hand): quotes, backslash, the common whitespace escapes, and other
/// control characters as \u00xx.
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

// ---------- tests ----------

/// Unit tests for the pure logic: config parsing, the hand-rolled HTTP head
/// and chunked-body readers, the body copiers, and the /v1/models scans.
/// `cargo test` runs these; the deploy path (`rustc -O src/main.rs`) strips
/// the whole module via cfg(test).
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// `ROUTER_UPSTREAMS` parsing: scheme and trailing slashes stripped,
    /// missing port defaults to 80, blank entries ignored, `?slots=` carried
    /// onto the upstream, and fresh upstreams start healthy and idle.
    #[test]
    fn parse_upstreams_basics() {
        let ups = parse_upstreams("http://a:1, http://b/, ,http://c:2?slots=4");
        assert_eq!(ups.len(), 3);
        assert_eq!((ups[0].host.as_str(), ups[0].port), ("a", 1));
        assert_eq!((ups[1].host.as_str(), ups[1].port), ("b", 80));
        assert_eq!((ups[2].host.as_str(), ups[2].port, ups[2].slots), ("c", 2, Some(4)));
        assert!(ups.iter().all(|u| u.healthy && u.inflight == 0 && u.requests == 0));
        assert!(parse_upstreams("").is_empty());
    }

    /// A bad port is a startup config error: panic at parse time, not later
    /// per request.
    #[test]
    #[should_panic(expected = "bad upstream port")]
    fn parse_upstreams_rejects_bad_port() {
        parse_upstreams("http://a:notaport");
    }

    /// `?slots=`: case-insensitive name, may sit among other params, and an
    /// absent or unparseable value degrades to no capacity rather than an
    /// error.
    #[test]
    fn parse_slots_variants() {
        assert_eq!(parse_slots("slots=4"), Some(4));
        assert_eq!(parse_slots("x=1&Slots=2"), Some(2));
        assert_eq!(parse_slots("x=1"), None);
        assert_eq!(parse_slots("slots=abc"), None);
        assert_eq!(parse_slots(""), None);
    }

    /// Header lookup ignores case and misses cleanly.
    #[test]
    fn header_lookup_is_case_insensitive() {
        let h = vec![("Content-Type".to_string(), "text/plain".to_string())];
        assert_eq!(header(&h, "content-type").as_deref(), Some("text/plain"));
        assert_eq!(header(&h, "x-missing"), None);
    }

    /// `read_head` splits the first line from the headers and stops at the
    /// blank line; the body after it stays unread.
    #[test]
    fn read_head_splits_line_and_headers() {
        let mut r = Cursor::new(b"HTTP/1.1 200 OK\r\nA: 1\r\nB: 2\r\n\r\nbody".to_vec());
        let (line, headers) = read_head(&mut r).unwrap();
        assert_eq!(line, "HTTP/1.1 200 OK");
        assert_eq!(headers, vec![("A".to_string(), "1".to_string()), ("B".to_string(), "2".to_string())]);
    }

    /// An empty stream is `UnexpectedEof`, not an empty head.
    #[test]
    fn read_head_rejects_empty() {
        let mut r = Cursor::new(Vec::new());
        assert!(matches!(read_head(&mut r), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof));
    }

    /// Chunked decoding concatenates chunk payloads and swallows the
    /// terminating chunk plus any trailers.
    #[test]
    fn read_chunked_decodes_body_and_trailers() {
        let mut r = Cursor::new(b"3\r\nabc\r\n4\r\nwxyz\r\n0\r\nX-T: 1\r\n\r\n".to_vec());
        assert_eq!(read_chunked(&mut r).unwrap(), b"abcwxyz");
    }

    /// Chunk-size lines may carry extensions; only the hex size matters.
    #[test]
    fn read_chunk_size_ignores_extensions() {
        let mut r = Cursor::new(b"1a;ext=1\r\n".to_vec());
        assert_eq!(read_chunk_size(&mut r).unwrap(), 26);
    }

    /// `drain_trailers` consumes to the blank line and leaves the rest of the
    /// stream untouched.
    #[test]
    fn drain_trailers_stops_at_blank() {
        let mut r = Cursor::new(b"X: 1\r\n\r\nrest".to_vec());
        drain_trailers(&mut r).unwrap();
        let mut s = String::new();
        r.read_to_string(&mut s).unwrap();
        assert_eq!(s, "rest");
    }

    /// `copy_exact` moves exactly n bytes and fails short of them, so a
    /// truncated upstream body errors instead of hanging.
    #[test]
    fn copy_exact_moves_n_or_fails() {
        let mut src = Cursor::new(b"abcdef".to_vec());
        let mut out = Vec::new();
        copy_exact(&mut src, &mut out, 4).unwrap();
        assert_eq!(out, b"abcd");
        let mut short = Cursor::new(b"ab".to_vec());
        let mut out2 = Vec::new();
        assert!(matches!(copy_exact(&mut short, &mut out2, 5), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof));
    }

    /// `copy_until_eof` drains everything.
    #[test]
    fn copy_until_eof_drains() {
        let mut src = Cursor::new(b"hello world".to_vec());
        let mut out = Vec::new();
        copy_until_eof(&mut src, &mut out).unwrap();
        assert_eq!(out, b"hello world");
    }

    /// `copy_chunked` re-emits well-formed framing: same payloads, lowercase
    /// hex sizes, trailers passed through verbatim.
    #[test]
    fn copy_chunked_reemits_framing() {
        let mut src = Cursor::new(b"3\r\nabc\r\n4\r\nwxyz\r\n0\r\nX-T: 1\r\n\r\n".to_vec());
        let mut out = Vec::new();
        copy_chunked(&mut src, &mut out).unwrap();
        assert_eq!(out, b"3\r\nabc\r\n4\r\nwxyz\r\n0\r\nX-T: 1\r\n\r\n");
    }

    /// The balanced-brace scan finds every model object, skips objects
    /// without an id, and survives nested braces inside one.
    #[test]
    fn extract_models_finds_objects() {
        let body = r#"{"object":"list","data":[{"id":"m1","object":"model"},{"id":"m2","nested":{"a":1}},{"object":"model"}]}"#;
        let got = extract_models(body);
        assert_eq!(got.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), vec!["m1", "m2"]);
        assert!(extract_models(r#"{"data":[]}"#).is_empty());
        assert!(extract_models("no data here").is_empty());
    }

    /// Id extraction returns the raw string slice; a backslash skips the next
    /// byte so an escaped quote inside the string does not end it (engine ids
    /// are flat strings, so escapes pass through as-is). Unterminated string:
    /// `None`.
    #[test]
    fn extract_id_handles_escapes() {
        assert_eq!(extract_id(r#"{"id":"m1"}"#).as_deref(), Some("m1"));
        assert_eq!(extract_id(r#"{"id":"a\"b"}"#).as_deref(), Some("a\\\"b"));
        assert_eq!(extract_id(r#"{"id":"unterminated"#), None);
        assert_eq!(extract_id(r#"{"object":"model"}"#), None);
    }

    /// `json_escape` escapes exactly what JSON requires and passes the rest
    /// through untouched.
    #[test]
    fn json_escape_escapes_required_chars() {
        assert_eq!(json_escape("a\"b\\c\n\td\u{1}"), "a\\\"b\\\\c\\n\\td\\u0001");
        assert_eq!(json_escape("plain-ok_1"), "plain-ok_1");
    }

    /// `client_label`: header values are trimmed, control characters stripped,
    /// long labels capped at 64; missing or empty header falls through to the UA.
    #[test]
    fn client_label_normalizes() {
        let h = vec![("X-Client-Project".to_string(), "  llmrouter\t".to_string())];
        assert_eq!(client_label(&h, "x-client-project", &[]), "llmrouter");
        assert_eq!(client_label(&[], "x-client-project", &[]), "unknown");
        let blank = vec![("X-Client-Project".to_string(), "   ".to_string())];
        assert_eq!(client_label(&blank, "x-client-project", &[]), "unknown");
        let long = vec![("X-Client-Project".to_string(), "a".repeat(100))];
        assert_eq!(client_label(&long, "x-client-project", &[]).len(), 64);
        let ctrl = vec![("X-Client-Project".to_string(), "pro\u{7}ject".to_string())];
        assert_eq!(client_label(&ctrl, "x-client-project", &[]), "project");
    }

    /// Without the project header the User-Agent chain applies: the header
    /// still wins when present; aliases from config override the built-in
    /// family labels; an unidentifiable UA is "unknown".
    #[test]
    fn client_label_falls_back_to_user_agent() {
        let ua = |v: &str| vec![("User-Agent".to_string(), v.to_string())];
        let both = vec![
            ("X-Client-Project".to_string(), "omp".to_string()),
            ("User-Agent".to_string(), "node".to_string()),
        ];
        assert_eq!(client_label(&both, "x-client-project", &[]), "omp");
        assert_eq!(client_label(&ua("HermesAgent/0.9.1"), "x-client-project", &[]), "hermes");
        assert_eq!(client_label(&ua("OpenAI/Python/2.11.0"), "x-client-project", &[]), "openai-python");
        assert_eq!(client_label(&ua("node"), "x-client-project", &[]), "node");
        assert_eq!(client_label(&ua("curl/8.7.1"), "x-client-project", &[]), "unknown");
        let aliases = parse_ua_labels("openai/python=hermes,node=pi");
        assert_eq!(client_label(&ua("OpenAI/Python/2.11.0"), "x-client-project", &aliases), "hermes");
        assert_eq!(client_label(&ua("node"), "x-client-project", &aliases), "pi");
    }

    /// `parse_ua_labels` drops malformed entries and lowercases patterns.
    #[test]
    fn parse_ua_labels_drops_malformed() {
        let labels = parse_ua_labels(" OpenAI/Python = Hermes , =x, broken, node=pi ");
        assert_eq!(
            labels,
            vec![
                ("openai/python".to_string(), "Hermes".to_string()),
                ("node".to_string(), "pi".to_string()),
            ]
        );
    }

    /// Slot claims hand out the lowest free slot, refuse when none is free or
    /// no capacity is configured, and a released slot is reused by the next
    /// claim.
    #[test]
    fn slot_claims_are_lowest_free_and_released() {
        let mut st = Stats {
            started: Instant::now(), requests_total: 0, retried_total: 0, errors_total: 0,
            upstreams: parse_upstreams("http://a:1?slots=2,http://b:2"), clients: HashMap::new(),
        };
        assert_eq!(st.begin_attempt(0, "p1"), Some(0));
        assert_eq!(st.begin_attempt(0, "p2"), Some(1));
        assert_eq!(st.begin_attempt(0, "p3"), None); // capacity full: still proxied
        assert_eq!(st.begin_attempt(1, "p1"), None); // no capacity configured: no slot claim
        st.end_attempt(0, "p1", Some(0), false);
        assert_eq!(st.begin_attempt(0, "p3"), Some(0)); // released slot reused
        st.end_attempt(0, "p2", Some(1), true);
        st.end_attempt(0, "p3", Some(0), false);
        st.end_attempt(1, "p1", None, false);
        assert!(st.upstreams[0].slot_holds.iter().all(|h| h.is_none()));
    }

    /// Routing prefers a free configured slot over a fully-held upstream even
    /// when the full one is less loaded, skips unhealthy upstreams, orders
    /// ties by config order, and treats unconfigured capacity as never full.
    #[test]
    fn route_order_prefers_free_slots_then_least_inflight() {
        let mut st = Stats {
            started: Instant::now(), requests_total: 0, retried_total: 0, errors_total: 0,
            upstreams: parse_upstreams("http://a:1?slots=4,http://b:2?slots=1,http://c:3"),
            clients: HashMap::new(),
        };
        st.upstreams[0].inflight = 2; // 4 slots, not full
        st.upstreams[1].inflight = 1; // 1 slot: full, and less loaded than a
        assert_eq!(route_order(&st.upstreams, &[]), vec![2, 0, 1]);
        assert_eq!(route_order(&st.upstreams, &[0]), vec![2, 1]); // tried upstreams drop out
        st.upstreams[1].healthy = false;
        assert_eq!(route_order(&st.upstreams, &[]), vec![2, 0]);
        st.upstreams[1].healthy = true;
        st.upstreams[1].inflight = 0; // free again: ties with c, config order
        assert_eq!(route_order(&st.upstreams, &[]), vec![1, 2, 0]);
    }

    /// Per-client counters track requests, inflight, and errors, including
    /// the per-upstream breakdown; end_attempt releases inflight exactly once.
    #[test]
    fn client_counters_track_attempts() {
        let mut st = Stats {
            started: Instant::now(), requests_total: 0, retried_total: 0, errors_total: 0,
            upstreams: parse_upstreams("http://a:1?slots=2"), clients: HashMap::new(),
        };
        st.clients.entry("p1".to_string()).or_default().requests += 1;
        let slot = st.begin_attempt(0, "p1");
        assert_eq!((st.clients["p1"].inflight, st.clients["p1"].by_upstream[&0].requests), (1, 1));
        st.end_attempt(0, "p1", slot, true);
        let c = &st.clients["p1"];
        assert_eq!((c.inflight, c.errors, c.by_upstream[&0].inflight, c.by_upstream[&0].errors), (0, 1, 0, 1));
        assert!(st.upstreams[0].slot_holds[0].is_none());
    }
    /// holds_vip is a bind probe: it succeeds only for addresses assigned
    /// to this host. 127.0.0.1 is always local; TEST-NET-1 (192.0.2.0/24)
    /// is reserved and never assigned, so both outcomes are deterministic
    /// offline.
    #[test]
    fn holds_vip_probes_local_addresses() {
        assert!(holds_vip(Ipv4Addr::LOCALHOST));
        assert!(!holds_vip("192.0.2.1".parse().unwrap()));
    }

}