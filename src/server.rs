use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{io::{AsyncRead, AsyncWrite}, net::{TcpListener, TcpStream}, sync::{broadcast, Mutex}, time};
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};

use crate::{aof::Aof, config::Config, protocol::{bulk, read_resp, write_resp, Resp}, store::Store};

#[derive(Default)]
pub struct Metrics {
    pub requests: AtomicU64,
    pub errors: AtomicU64,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub evictions: AtomicU64,
}

pub struct State {
    pub store: Store,
    pub aof: Aof,
    pub password_hash: Option<[u8; 32]>,
    pub pubsub: Mutex<std::collections::HashMap<String, broadcast::Sender<String>>>,
    pub metrics: Metrics,
}
impl State {
    pub fn new(cfg: &Config) -> Self {
        Self {
            store: Store::new(cfg.max_memory_mb.max(1) * 1024 * 1024),
            aof: Aof::new(cfg.aof.clone()),
            password_hash: cfg.password.as_ref().map(|p| Sha256::digest(p.as_bytes()).into()),
            pubsub: Mutex::new(std::collections::HashMap::new()),
            metrics: Metrics::default(),
        }
    }
    async fn publish(&self, channel: &str, message: String) -> usize {
        let map = self.pubsub.lock().await;
        map.get(channel).map(|tx| tx.send(message).unwrap_or(0)).unwrap_or(0)
    }
    async fn subscribe(&self, channel: &str) -> broadcast::Receiver<String> {
        let mut map = self.pubsub.lock().await;
        map.entry(channel.to_owned()).or_insert_with(|| broadcast::channel(1024).0).subscribe()
    }
    async fn command(&self, args: Vec<String>) -> Result<Resp> {
        if args.is_empty() { anyhow::bail!("empty command"); }
        self.metrics.requests.fetch_add(1, Ordering::Relaxed);
        let cmd = args[0].to_ascii_uppercase();
        let a = |i: usize, name: &str| args.get(i).ok_or_else(|| anyhow::anyhow!("missing {name}"));
        match cmd.as_str() {
            "PING" => Ok(if args.len() > 1 { bulk(&args[1]) } else { Resp::Simple("PONG".into()) }),
            "SET" => {
                if args.len() < 3 { anyhow::bail!("usage: SET key value [EX seconds]"); }
                let ttl = if args.len() == 5 && args[3].eq_ignore_ascii_case("EX") {
                    Some(args[4].parse::<u64>().context("invalid EX seconds")?)
                } else if args.len() == 3 { None } else { anyhow::bail!("supported syntax: SET key value [EX seconds]"); };
                self.store.set(args[1].clone(), args[2].clone(), ttl).await?;
                self.aof.append(&args).await?;
                Ok(Resp::Simple("OK".into()))
            }
            "GET" => {
                if args.len() != 2 { anyhow::bail!("wrong number of arguments for GET"); }
                let value = self.store.get(a(1, "key")?).await;
                if value.is_some() { self.metrics.hits.fetch_add(1, Ordering::Relaxed); }
                else { self.metrics.misses.fetch_add(1, Ordering::Relaxed); }
                Ok(value.map(bulk).unwrap_or(Resp::Bulk(None)))
            }
            "MGET" => {
                if args.len() < 2 { anyhow::bail!("MGET requires at least one key"); }
                let mut values = Vec::with_capacity(args.len() - 1);
                for key in args.iter().skip(1) {
                    values.push(self.store.get(key).await.map(bulk).unwrap_or(Resp::Bulk(None)));
                }
                Ok(Resp::Array(Some(values)))
            }
            "MSET" => {
                if args.len() < 3 || args.len() % 2 == 0 { anyhow::bail!("MSET requires key/value pairs"); }
                for pair in args[1..].chunks_exact(2) {
                    self.store.set(pair[0].clone(), pair[1].clone(), None).await?;
                }
                self.aof.append(&args).await?;
                Ok(Resp::Simple("OK".into()))
            }
            "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
                let key = a(1, "key")?;
                let amount = match cmd.as_str() {
                    "INCR" => 1,
                    "DECR" => -1,
                    "INCRBY" => a(2, "increment")?.parse::<i64>().context("invalid integer")?,
                    _ => a(2, "decrement")?.parse::<i64>().context("invalid integer")?.checked_neg().ok_or_else(|| anyhow::anyhow!("integer overflow"))?,
                };
                let value = self.store.incr_by(key, amount).await?;
                self.aof.append(&args).await?;
                Ok(Resp::Integer(value))
            }
            "APPEND" => {
                if args.len() != 3 { anyhow::bail!("APPEND key value"); }
                let len = self.store.append(a(1, "key")?, a(2, "value")?).await?;
                self.aof.append(&args).await?;
                Ok(Resp::Integer(len as i64))
            }
            "EXPIRE" => {
                if args.len() != 3 { anyhow::bail!("EXPIRE key seconds"); }
                let ttl = a(2, "seconds")?.parse::<u64>().context("invalid seconds")?;
                let changed = self.store.expire(a(1, "key")?, ttl).await;
                if changed { self.aof.append(&args).await?; }
                Ok(Resp::Integer(changed as i64))
            }
            "PERSIST" => {
                if args.len() != 2 { anyhow::bail!("PERSIST key"); }
                let changed = self.store.persist(a(1, "key")?).await;
                if changed { self.aof.append(&args).await?; }
                Ok(Resp::Integer(changed as i64))
            }
            "DEL" => {
                let mut count = 0;
                for key in args.iter().skip(1) {
                    if self.store.del(key).await { count += 1; }
                }
                if count > 0 { self.aof.append(&args).await?; }
                Ok(Resp::Integer(count))
            }
            "EXISTS" => {
                let mut count = 0;
                for key in args.iter().skip(1) { if self.store.get(key).await.is_some() { count += 1; } }
                Ok(Resp::Integer(count))
            }
            "TTL" => Ok(Resp::Integer(self.store.ttl(a(1, "key")?).await.unwrap_or(-2))),
            "KEYS" => {
                let keys = self.store.keys().await;
                Ok(Resp::Array(Some(keys.into_iter().map(bulk).collect())))
            }
            "PUBLISH" => {
                let channel = a(1, "channel")?;
                let message = a(2, "message")?.to_string();
                Ok(Resp::Integer(self.publish(channel, message).await as i64))
            }
            "SUBSCRIBE" => anyhow::bail!("SUBSCRIBE is handled by connection loop"),
            "INFO" => {
                let info = format!(
                    "# Cacheman\r\nversion:3.0.0-dev\r\nkeys:{}\r\nused_memory:{}\r\nrequests:{}\r\nerrors:{}\r\nhits:{}\r\nmisses:{}\r\n",
                    self.store.len().await, self.store.used_bytes().await,
                    self.metrics.requests.load(Ordering::Relaxed), self.metrics.errors.load(Ordering::Relaxed),
                    self.metrics.hits.load(Ordering::Relaxed), self.metrics.misses.load(Ordering::Relaxed)
                );
                Ok(bulk(info))
            }
            "AUTH" => {
                let supplied = a(1, "password")?;
                match self.password_hash {
                    None => Ok(Resp::Simple("OK".into())),
                    Some(expected) => {
                        let got: [u8; 32] = Sha256::digest(supplied.as_bytes()).into();
                        if bool::from(expected.ct_eq(&got)) { Ok(Resp::Simple("OK".into())) }
                        else { anyhow::bail!("invalid password") }
                    }
                }
            }
            "QUIT" => Ok(Resp::Simple("OK".into())),
            "REPLCONF" => Ok(Resp::Simple("OK".into())),
            "SYNC" => {
                // Cacheman-native full snapshot transfer. Not Redis replication protocol.
                let snapshot = self.store.snapshot().await;
                let rows = snapshot.into_iter().map(|(k,v,exp)| Resp::Array(Some(vec![
                    bulk(k), bulk(v), Resp::Integer(exp.map(|x| x as i64).unwrap_or(-1))
                ]))).collect();
                Ok(Resp::Array(Some(rows)))
            }
            _ => anyhow::bail!("unknown command"),
        }
    }
}

async fn connection<S>(stream: S, state: Arc<State>) -> Result<()>
where S: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut authed = state.password_hash.is_none();
    let mut subs: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    loop {
        let request = match read_resp(&mut reader).await {
            Ok(Some(v)) => v,
            Ok(None) => break,
            Err(e) => { state.metrics.errors.fetch_add(1, Ordering::Relaxed); return Err(e); }
        };
        let args = match request.command() {
            Ok(v) => v,
            Err(e) => { write_resp(&mut writer, &Resp::Error(e.to_string())).await?; continue; }
        };
        if args.first().map(|s| s.eq_ignore_ascii_case("AUTH")).unwrap_or(false) {
            let reply = state.command(args).await;
            match reply {
                Ok(v) => { authed = true; write_resp(&mut writer, &v).await?; }
                Err(e) => write_resp(&mut writer, &Resp::Error(e.to_string())).await?,
            }
            continue;
        }
        if !authed {
            write_resp(&mut writer, &Resp::Error("NOAUTH Authentication required".into())).await?;
            continue;
        }
        if args.first().map(|s| s.eq_ignore_ascii_case("SUBSCRIBE")).unwrap_or(false) {
            if args.len() < 2 {
                write_resp(&mut writer, &Resp::Error("SUBSCRIBE channel".into())).await?;
                continue;
            }
            let channel = args[1].clone();
            let mut rx = state.subscribe(&channel).await;
            write_resp(&mut writer, &Resp::Array(Some(vec![bulk("subscribe"), bulk(&channel), Resp::Integer(1)]))).await?;
            // Subscription output is intentionally isolated per connection; a single writer task
            // serializes messages and ordinary command responses are not supported in subscribed mode.
            let (tx, mut rx_out) = tokio::sync::mpsc::channel::<Resp>(128);
            let task = tokio::spawn(async move {
                while let Ok(message) = rx.recv().await {
                    let event = Resp::Array(Some(vec![bulk("message"), bulk(&channel), bulk(message)]));
                    if tx.send(event).await.is_err() { break; }
                }
            });
            let output_task = tokio::spawn(async move {
                while let Some(event) = rx_out.recv().await {
                    if write_resp(&mut writer, &event).await.is_err() { break; }
                }
            });
            subs.push(task);
            subs.push(output_task);
            break;
        }
        let quit = args.first().map(|s| s.eq_ignore_ascii_case("QUIT")).unwrap_or(false);
        match state.command(args).await {
            Ok(v) => write_resp(&mut writer, &v).await?,
            Err(e) => {
                state.metrics.errors.fetch_add(1, Ordering::Relaxed);
                write_resp(&mut writer, &Resp::Error(e.to_string())).await?;
            }
        }
        if quit { break; }
    }
    for task in subs { task.abort(); }
    Ok(())
}

pub async fn run(cfg: Config) -> Result<()> {
    let state = Arc::new(State::new(&cfg));
    // Replay append-only log. Only mutating commands are accepted during replay.
    for args in state.aof.read_all().await? {
        if args.first().map(|c| c.eq_ignore_ascii_case("SET")).unwrap_or(false) {
            if args.len() >= 3 {
                let ttl = if args.len() == 5 && args[3].eq_ignore_ascii_case("EX") {
                    args[4].parse::<u64>().ok()
                } else { None };
                state.store.set(args[1].clone(), args[2].clone(), ttl).await?;
            }
        } else if args.first().map(|c| c.eq_ignore_ascii_case("DEL")).unwrap_or(false) {
            for key in args.iter().skip(1) { state.store.del(key).await; }
        } else if args.first().map(|c| c.eq_ignore_ascii_case("MSET")).unwrap_or(false) {
            for pair in args[1..].chunks_exact(2) { state.store.set(pair[0].clone(), pair[1].clone(), None).await?; }
        } else if args.first().map(|c| c.eq_ignore_ascii_case("INCR")).unwrap_or(false) {
            state.store.incr_by(&args[1], 1).await?;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("DECR")).unwrap_or(false) {
            state.store.incr_by(&args[1], -1).await?;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("INCRBY")).unwrap_or(false) && args.len() == 3 {
            state.store.incr_by(&args[1], args[2].parse()?).await?;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("DECRBY")).unwrap_or(false) && args.len() == 3 {
            let amount = args[2].parse::<i64>()?.checked_neg().ok_or_else(|| anyhow::anyhow!("integer overflow"))?;
            state.store.incr_by(&args[1], amount).await?;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("APPEND")).unwrap_or(false) && args.len() == 3 {
            state.store.append(&args[1], &args[2]).await?;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("EXPIRE")).unwrap_or(false) && args.len() == 3 {
            state.store.expire(&args[1], args[2].parse()?).await;
        } else if args.first().map(|c| c.eq_ignore_ascii_case("PERSIST")).unwrap_or(false) && args.len() == 2 {
            state.store.persist(&args[1]).await;
        }
    }

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&addr).await.with_context(|| format!("binding {addr}"))?;
    info!(%addr, "Cacheman listening");

    if cfg.tls_cert.is_some() != cfg.tls_key.is_some() {
        anyhow::bail!("TLS requires both --tls-cert and --tls-key");
    }
    let tls = if let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) {
        Some(load_tls(cert, key).await?)
    } else { None };

    let maint_state = Arc::clone(&state);
    let interval = cfg.maintenance_seconds.max(1);
    let maint = tokio::spawn(async move {
        let mut ticker = time::interval(Duration::from_secs(interval));
        loop {
            ticker.tick().await;
            let n = maint_state.store.cleanup().await;
            if n > 0 { info!(expired = n, "expired keys removed"); }
        }
    });

    if let Some(upstream) = cfg.replica_of.clone() {
        let replica_state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(e) = replicate_from(&upstream, replica_state).await {
                warn!(error = %e, "replication worker stopped");
            }
        });
    }

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let client_state = Arc::clone(&state);
                if let Some(acceptor) = tls.clone() {
                    tokio::spawn(async move {
                        match acceptor.accept(stream).await {
                            Ok(stream) => if let Err(e) = connection(stream, client_state).await { warn!(%peer, error=%e, "TLS client failed"); },
                            Err(e) => warn!(%peer, error=%e, "TLS handshake failed"),
                        }
                    });
                } else {
                    tokio::spawn(async move {
                        if let Err(e) = connection(stream, client_state).await { warn!(%peer, error=%e, "client failed"); }
                    });
                }
            }
            signal = tokio::signal::ctrl_c() => {
                signal.context("failed to listen for Ctrl+C")?;
                info!("shutdown requested; stopping accept loop");
                break;
            }
        }
    }
    maint.abort();
    info!("Cacheman shutdown complete");
    Ok(())
}

async fn load_tls(cert_path: &std::path::Path, key_path: &std::path::Path) -> Result<TlsAcceptor> {
    let cert_data = tokio::fs::read(cert_path).await?;
    let key_data = tokio::fs::read(key_path).await?;
    let certs = rustls_pemfile::certs(&mut std::io::BufReader::new(cert_data.as_slice()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(key_data.as_slice()))?
        .ok_or_else(|| anyhow::anyhow!("no private key found"))?;
    let config = tokio_rustls::rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn replicate_from(upstream: &str, state: Arc<State>) -> Result<()> {
    let stream = TcpStream::connect(upstream).await.context("connecting to upstream")?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    write_resp(&mut writer, &Resp::Array(Some(vec![bulk("SYNC")]))).await?;
    let snapshot = read_resp(&mut reader).await?.ok_or_else(|| anyhow::anyhow!("upstream closed during SYNC"))?;
    if let Resp::Array(Some(rows)) = snapshot {
        for row in rows {
            if let Resp::Array(Some(fields)) = row {
                if fields.len() == 3 {
                    let key = fields[0].text().unwrap_or_default();
                    let value = fields[1].text().unwrap_or_default();
                    let exp = match fields[2] { Resp::Integer(n) if n >= 0 => Some(n as u64), _ => None };
                    let ttl = exp.map(|t| t.saturating_sub(crate::store::Store::now_ms()) / 1000);
                    if exp.map(|t| t > crate::store::Store::now_ms()).unwrap_or(true) {
                        state.store.set(key, value, ttl).await?;
                    }
                }
            }
        }
    } else { anyhow::bail!("upstream returned invalid SYNC snapshot"); }
    info!(%upstream, "initial full snapshot replicated; live streaming is not yet enabled");
    Ok(())
}
