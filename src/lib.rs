//! Кэш на Redis — реализация порта `Cache`.
//!
//! Подключается наличием `REDIS_URL`. Нет переменной — порт не предоставляется,
//! и `kernel::cache::cached` просто считает значение каждый раз. Это и есть
//! способ включать кэш там, где экземпляров приложения больше одного, не трогая
//! код тех, кто кэшем пользуется.
//!
//! Соединение мультиплексированное, одно на процесс: пул под кэш — это когда
//! ожидание соединения дороже самого запроса, а тут запрос это GET по ключу.
use async_trait::async_trait;
use svod_kernel::cache::Cache;
use svod_kernel::error::{ApiResult, AppError};

const REDIS_URL: &str = "REDIS_URL";

/// Префикс ключей: в одной базе Redis может жить несколько приложений, и
/// «почистить кэш» не должно означать «снести чужое».
const PREFIX: &str = "cache:";

pub struct RedisCache {
    conn: redis::aio::MultiplexedConnection,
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
        let mut c = self.conn.clone();
        redis::cmd("GET")
            .arg(Self::key(key))
            .query_async(&mut c)
            .await
            .map_err(oops)
    }

    async fn set(&self, key: &str, value: &[u8], ttl_secs: u64) -> ApiResult<()> {
        let mut c = self.conn.clone();
        // SET ... EX: срок ставится тем же запросом. Отдельным EXPIRE значение
        // может пережить упавший процесс и остаться в кэше навсегда.
        redis::cmd("SET")
            .arg(Self::key(key))
            .arg(value)
            .arg("EX")
            .arg(ttl_secs.max(1))
            .query_async::<()>(&mut c)
            .await
            .map_err(oops)
    }

    async fn delete(&self, key: &str) -> ApiResult<()> {
        let mut c = self.conn.clone();
        redis::cmd("DEL")
            .arg(Self::key(key))
            .query_async::<()>(&mut c)
            .await
            .map_err(oops)
    }
}

#[async_trait]
impl svod_kernel::platform::ReadinessProbe for RedisCache {
    async fn is_ready(&self) -> bool {
        redis::cmd("PING")
            .query_async::<String>(&mut self.conn.clone())
            .await
            .is_ok_and(|reply| reply == "PONG")
    }
}

pub struct CacheRedisPlugin {
    readiness: bool,
}

#[allow(non_upper_case_globals)]
pub const CacheRedisPlugin: CacheRedisPlugin = CacheRedisPlugin { readiness: false };

impl CacheRedisPlugin {
    /// Только для продуктов, которые не должны принимать запросы без Redis.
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
            name: "Кэш (Redis)",
            deps: &[],
            default_enabled: true,
            requires: &[],
            provides: if svod_kernel::config::str_var(REDIS_URL).is_some() {
                &[<dyn Cache as svod_kernel::platform::Port>::NAME]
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
        let Some(url) = svod_kernel::config::str_var(REDIS_URL) else {
            anyhow::ensure!(!self.readiness, "REDIS_URL is required");
            return Ok(());
        };
        // Недоступный redis на старте — не повод не подняться: кэш
        // необязателен по определению, приложение будет считать само.
        match redis::Client::open(url.as_str()) {
            Ok(client) => match client.get_multiplexed_async_connection().await {
                Ok(conn) => {
                    let cache = std::sync::Arc::new(RedisCache { conn });
                    if self.readiness {
                        platform.add_readiness_probe(cache.clone());
                    }
                    platform.provide::<dyn Cache>(cache);
                    tracing::info!("кэш: redis подключён");
                }
                Err(e) if self.readiness => return Err(e.into()),
                Err(e) => tracing::warn!("кэш: redis недоступен, работаем без кэша: {e}"),
            },
            Err(e) if self.readiness => return Err(e.into()),
            Err(e) => tracing::warn!("кэш: неверный REDIS_URL, работаем без кэша: {e}"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Префикс обязателен: без него «почистить кэш» задело бы чужие ключи в той
    /// же базе Redis — там же живёт шина событий.
    #[test]
    fn cache_keys_use_a_dedicated_prefix() {
        assert_eq!(RedisCache::key("overview"), "cache:overview");
    }
}
