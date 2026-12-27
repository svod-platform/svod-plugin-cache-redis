//! Redis provider for the `Cache` and `Quotas` ports.
//!
//! The cache and quotas share one multiplexed connection to the primary. Without Redis, the cache
//! is bypassed and quota grants are blocked.
use std::time::Duration;

use async_trait::async_trait;
use connection::{Redis, Source};
use svod_kernel::cache::{Cache, Quotas};
use svod_kernel::config::{flag, str_var};
use svod_kernel::error::{ApiResult, AppError};

mod connection;
mod quota;

const IO_TIMEOUT: Duration = Duration::from_secs(1);

const REDIS_URL: &str = "REDIS_URL";
const SENTINELS: &str = "REDIS_SENTINEL_URLS";
const SENTINEL_MASTER: &str = "REDIS_SENTINEL_MASTER";

pub fn redis_configured() -> bool {
    [REDIS_URL, SENTINELS]
        .into_iter()
        .any(|name| str_var(name).is_some() || str_var(&format!("{name}_FILE")).is_some())
}

fn config_value(name: &str) -> anyhow::Result<Option<String>> {
    let value = str_var(name);
    let Some(file) = str_var(&format!("{name}_FILE")) else {
        return Ok(value);
    };
    anyhow::ensure!(
        value.is_none(),
        "configure only one of {name} and {name}_FILE"
    );
    let content =
        std::fs::read_to_string(file).map_err(|_| anyhow::anyhow!("could not read {name}_FILE"))?;
    let content = content.trim();
    anyhow::ensure!(!content.is_empty(), "{name}_FILE is empty");
    Ok(Some(content.to_owned()))
}

fn configured_source() -> anyhow::Result<Source> {
    let data = config_value(REDIS_URL)?;
    let sentinels = config_value(SENTINELS)?;
    if let Some(sentinels) = sentinels {
        let master = str_var(SENTINEL_MASTER)
            .ok_or_else(|| anyhow::anyhow!("{SENTINEL_MASTER} is required with {SENTINELS}"))?;
        return Source::sentinel(&sentinels, master.trim(), data.as_deref());
    }
    anyhow::ensure!(
        str_var(SENTINEL_MASTER).is_none(),
        "{SENTINELS} is required with {SENTINEL_MASTER}"
    );
    let url = data.ok_or_else(|| anyhow::anyhow!("{REDIS_URL} or {SENTINELS} is required"))?;
    Source::direct(&url).map_err(|_| anyhow::anyhow!("invalid {REDIS_URL}"))
}

/// Resolve the configured Redis primary for clients that own their connection.
pub async fn resolve_primary() -> anyhow::Result<redis::ConnectionInfo> {
    Ok(configured_source()?
        .primary()
        .await?
        .get_connection_info()
        .clone())
}

/// Key prefix: multiple applications can share a Redis database, and “clear the cache” must not
/// mean “delete someone else’s data.”
const PREFIX: &str = "cache:";

pub struct RedisCache {
    conn: Redis,
    allow_degraded: bool,
}

impl RedisCache {
    fn key(k: &str) -> String {
        format!("{PREFIX}{k}")
    }
}

fn oops<E: std::fmt::Display>(e: E) -> AppError {
    AppError::Internal(format!("redis: {e}"))
}

#[async_trait]
impl Cache for RedisCache {
    async fn get(&self, key: &str) -> ApiResult<Option<Vec<u8>>> {
        self.conn
            .execute("cache", |mut c| async move {
                redis::cmd("GET")
                    .arg(Self::key(key))
                    .query_async(&mut c)
                    .await
            })
            .await
            .map_err(oops)
    }

    async fn set(&self, key: &str, value: &[u8], ttl_secs: u64) -> ApiResult<()> {
        self.conn
            .execute("cache", |mut c| async move {
                redis::cmd("SET")
                    .arg(Self::key(key))
                    .arg(value)
                    .arg("EX")
                    .arg(ttl_secs.max(1))
                    .query_async(&mut c)
                    .await
            })
            .await
            .map_err(oops)
    }

    async fn delete(&self, key: &str) -> ApiResult<()> {
        self.conn
            .execute("cache", |mut c| async move {
                redis::cmd("DEL")
                    .arg(Self::key(key))
                    .query_async(&mut c)
                    .await
            })
            .await
            .map_err(oops)
    }
}

impl RedisCache {
    async fn ping(&self) -> bool {
        let ready = self
            .conn
            .execute("readiness", |mut conn| async move {
                redis::cmd("PING").query_async::<String>(&mut conn).await
            })
            .await
            .is_ok_and(|reply| reply == "PONG");
        svod_kernel::telemetry::gauge("redis", "ready", if ready { 1 } else { 0 });
        ready
    }
}

#[async_trait]
impl svod_kernel::platform::ReadinessProbe for RedisCache {
    async fn is_ready(&self) -> bool {
        self.ping().await || self.allow_degraded
    }
}

#[async_trait]
impl svod_kernel::diagnostics::Probe for RedisCache {
    async fn check(&self, _: i64) -> anyhow::Result<Vec<svod_kernel::diagnostics::Check>> {
        use svod_kernel::diagnostics::{Check, Status};
        let started = std::time::Instant::now();
        let healthy = self.ping().await;
        let mut check = Check::new(
            "redis",
            if healthy {
                Status::Healthy
            } else {
                Status::Down
            },
        )
        .measure("ping_micros", started.elapsed().as_micros() as i64)
        .measure("allow_degraded", i64::from(self.allow_degraded));
        // ACLs may allow cache operations but intentionally deny INFO.
        if healthy
            && let Ok(info) = self
                .conn
                .execute("info", |mut c| async move {
                    redis::cmd("INFO").query_async::<String>(&mut c).await
                })
                .await
        {
            for line in info.lines() {
                if let Some((key, raw)) = line.split_once(':')
                    && matches!(
                        key,
                        "connected_clients"
                            | "blocked_clients"
                            | "used_memory"
                            | "maxmemory"
                            | "evicted_keys"
                            | "keyspace_hits"
                            | "keyspace_misses"
                            | "rejected_connections"
                            | "instantaneous_ops_per_sec"
                    )
                    && let Ok(value) = raw.parse()
                {
                    check = check.measure(key, value);
                }
            }
        }
        Ok(vec![check])
    }
}

pub struct CacheRedisPlugin {
    readiness: bool,
}

impl CacheRedisPlugin {
    pub const fn optional() -> Self {
        Self { readiness: false }
    }

    /// Only for products that must not accept requests without Redis.
    pub const fn required() -> Self {
        Self { readiness: true }
    }
}

#[async_trait]
impl svod_kernel::plugin::Plugin for CacheRedisPlugin {
    fn manifest(&self) -> svod_kernel::plugin::PluginManifest {
        svod_kernel::plugin::PluginManifest {
            id: "cache-redis",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            name: "Cache (Redis)",
            deps: &[],
            default_enabled: true,
            requires: &[],
            provides: if self.readiness || redis_configured() || str_var(SENTINEL_MASTER).is_some()
            {
                &[
                    <dyn Cache as svod_kernel::platform::Port>::NAME,
                    <dyn Quotas as svod_kernel::platform::Port>::NAME,
                ]
            } else {
                &[]
            },
            features: &["cache"],
        }
    }

    fn routes(&self) -> axum::Router<svod_kernel::AppState> {
        axum::Router::new()
    }

    async fn provide_ports(
        &self,
        platform: &mut svod_kernel::platform::Platform,
    ) -> anyhow::Result<()> {
        if !self.readiness && !redis_configured() && str_var(SENTINEL_MASTER).is_none() {
            return Ok(());
        }
        let source = match configured_source() {
            Ok(source) => source,
            Err(err) if !self.readiness => {
                tracing::warn!(%err, "cache: invalid Redis configuration");
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let conn = Redis::new(source);
        let allow_degraded = flag("REDIS_ALLOW_DEGRADED");
        if self.readiness && !allow_degraded {
            conn.execute("readiness", |mut conn| async move {
                redis::cmd("PING").query_async::<String>(&mut conn).await
            })
            .await?;
        }
        let cache = std::sync::Arc::new(RedisCache {
            conn,
            allow_degraded,
        });
        if self.readiness {
            platform.add_readiness_probe(cache.clone());
        }
        platform
            .provide_named::<dyn svod_kernel::diagnostics::Probe>("cache-redis", cache.clone())?;
        platform.provide::<dyn Cache>(cache.clone());
        platform.provide::<dyn Quotas>(cache);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The prefix is required: without it, “clear the cache” would affect other keys in the same
    /// Redis database, where the event bus also lives.
    #[test]
    fn cache_keys_use_a_dedicated_prefix() {
        assert_eq!(RedisCache::key("overview"), "cache:overview");
    }
}
