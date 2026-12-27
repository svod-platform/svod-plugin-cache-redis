use std::{future::Future, sync::Arc, time::Duration};

use redis::{
    AsyncConnectionConfig, Client, ConnectionAddr, ErrorKind, RedisError, RedisResult, TlsMode,
    aio::MultiplexedConnection,
    sentinel::{SentinelClient, SentinelNodeConnectionInfo, SentinelServerType},
};
use tokio::{sync::Mutex, time::Instant};

use super::IO_TIMEOUT;

const CHECK_PRIMARY: Duration = Duration::from_secs(3);
const RETRY_DELAY: Duration = Duration::from_millis(250);
const DISCOVERY_BUDGET: Duration = Duration::from_millis(600);

#[derive(Clone)]
pub(super) struct Redis(Arc<Mutex<State>>);

struct State {
    source: Source,
    current: Option<Socket>,
    next_attempt: Instant,
    generation: u64,
}

struct Socket {
    addr: ConnectionAddr,
    conn: MultiplexedConnection,
    generation: u64,
    checked: Instant,
}

pub(super) enum Source {
    Direct(Box<Client>),
    Sentinel(Vec<SentinelClient>),
}

impl Source {
    pub(super) async fn primary(&mut self) -> RedisResult<Client> {
        match self {
            Self::Direct(client) => Ok((**client).clone()),
            Self::Sentinel(sentinels) => {
                let mut last = unavailable();
                let budget = DISCOVERY_BUDGET / sentinels.len() as u32;
                for sentinel in sentinels {
                    match tokio::time::timeout(budget, sentinel.async_get_client()).await {
                        Ok(Ok(client)) => return Ok(client),
                        Ok(Err(err)) if !unavailable_error(&err) || unavailable_error(&last) => {
                            last = err
                        }
                        _ => (),
                    }
                }
                Err(last)
            }
        }
    }

    pub(super) fn direct(url: &str) -> RedisResult<Self> {
        Ok(Self::Direct(Box::new(Client::open(url)?)))
    }

    pub(super) fn sentinel(urls: &str, master: &str, data: Option<&str>) -> anyhow::Result<Self> {
        let mut endpoints = Vec::new();
        let node = if let Some(data) = data {
            let client = Client::open(data).map_err(|_| anyhow::anyhow!("invalid REDIS_URL"))?;
            let info = client.get_connection_info();
            let node = SentinelNodeConnectionInfo::default()
                .set_redis_connection_info(info.redis_settings().clone());
            match info.addr() {
                ConnectionAddr::TcpTls {
                    insecure: false, ..
                } => node.set_tls_mode(TlsMode::Secure),
                ConnectionAddr::Tcp(..) => node,
                _ => anyhow::bail!(
                    "REDIS_URL must be a TCP URL (use certificate verification with TLS)"
                ),
            }
        } else {
            SentinelNodeConnectionInfo::default()
        };
        for url in urls.split(',').map(str::trim) {
            anyhow::ensure!(
                !url.is_empty() && endpoints.len() < 7,
                "configure one to seven Sentinel URLs"
            );
            endpoints.push(
                SentinelClient::build(
                    vec![url],
                    master,
                    Some(node.clone()),
                    SentinelServerType::Master,
                )
                .map_err(|_| anyhow::anyhow!("invalid REDIS_SENTINEL_URLS entry"))?,
            );
        }
        Ok(Self::Sentinel(endpoints))
    }
}

impl Redis {
    pub(super) fn new(source: Source) -> Self {
        Self(Arc::new(Mutex::new(State {
            source,
            current: None,
            next_attempt: Instant::now(),
            generation: 0,
        })))
    }

    pub(super) async fn socket(&self) -> RedisResult<(MultiplexedConnection, u64)> {
        let mut state = self.0.lock().await;
        if let Some(socket) = &state.current
            && (matches!(&state.source, Source::Direct(_))
                || socket.checked.elapsed() < CHECK_PRIMARY)
        {
            return Ok((socket.conn.clone(), socket.generation));
        }
        if Instant::now() < state.next_attempt {
            return Err(unavailable());
        }
        state.next_attempt = Instant::now() + RETRY_DELAY;
        let client = state.source.primary().await?;
        let addr = client.get_connection_info().addr().clone();
        if let Some(socket) = &mut state.current
            && socket.addr == addr
        {
            socket.checked = Instant::now();
            return Ok((socket.conn.clone(), socket.generation));
        }
        state.current = None;
        let conn = client
            .get_multiplexed_async_connection_with_config(
                &AsyncConnectionConfig::new().set_connection_timeout(Some(IO_TIMEOUT)),
            )
            .await?;
        state.generation = state.generation.wrapping_add(1);
        let generation = state.generation;
        state.current = Some(Socket {
            addr,
            conn: conn.clone(),
            checked: Instant::now(),
            generation,
        });
        Ok((conn, generation))
    }

    pub(super) async fn execute<T, F, Fut>(&self, component: &str, operation: F) -> RedisResult<T>
    where
        F: FnOnce(MultiplexedConnection) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        let started = Instant::now();
        let mut generation = None;
        let result = tokio::time::timeout(IO_TIMEOUT, async {
            let (socket, id) = self.socket().await?;
            generation = Some(id);
            operation(socket).await
        })
        .await
        .unwrap_or_else(|_| Err(unavailable()));
        if result.as_ref().is_err_and(unavailable_error)
            && let Some(id) = generation
            && let Ok(mut state) = self.0.try_lock()
            && state
                .current
                .as_ref()
                .is_some_and(|socket| socket.generation == id)
        {
            state.current = None;
            state.next_attempt = Instant::now() + RETRY_DELAY;
        }
        svod_kernel::telemetry::observe("redis", component, started.elapsed(), result.is_ok());
        result
    }
}

pub(super) fn unavailable_error(err: &RedisError) -> bool {
    err.is_io_error()
        || err.kind() == ErrorKind::MasterNameNotFoundBySentinel
        || matches!(
            err.code(),
            Some("READONLY" | "MASTERDOWN" | "NOREPLICAS" | "LOADING" | "CLUSTERDOWN" | "TRYAGAIN")
        )
}

fn unavailable() -> RedisError {
    (ErrorKind::Io, "Redis unavailable").into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_outage_is_distinct_from_a_command_bug() {
        assert!(unavailable_error(&unavailable()));
        assert!(!unavailable_error(
            &(ErrorKind::UnexpectedReturnType, "invalid reply").into()
        ));
    }

    #[test]
    fn sentinel_rejects_empty_endpoints_and_non_tcp_data_template() {
        assert!(Source::sentinel("redis://localhost:26379,", "service", None).is_err());
        assert!(
            Source::sentinel(
                "redis://localhost:26379",
                "service",
                Some("redis+unix:///tmp/redis.sock")
            )
            .is_err()
        );
        assert!(
            Source::sentinel(
                "redis://localhost:26379,redis://localhost:26380",
                "service",
                Some("redis://user:secret@localhost/1")
            )
            .is_ok()
        );
    }
}
