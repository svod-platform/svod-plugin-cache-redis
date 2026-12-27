use std::sync::LazyLock;

use async_trait::async_trait;
use redis::{Script, aio::MultiplexedConnection};
use svod_kernel::cache::{Limits, QuotaOutcome, QuotaPermit, Quotas};
use svod_kernel::error::{ApiResult, AppError};
use tokio::runtime::Handle;
use uuid::Uuid;

use super::{IO_TIMEOUT, Redis, RedisCache, connection::unavailable_error};

const LIMITS_KEY: &str = "quota:limits";

static ACQUIRE: LazyLock<Script> = LazyLock::new(|| Script::new(include_str!("acquire.lua")));
static FINISH: LazyLock<Script> = LazyLock::new(|| Script::new(include_str!("finish.lua")));

fn key(kind: &str, id: &str) -> String {
    format!("quota:{kind}:{id}")
}

async fn quota_io<T, Fut>(
    redis: &Redis,
    operation: impl FnOnce(MultiplexedConnection) -> Fut,
) -> ApiResult<T>
where
    Fut: Future<Output = redis::RedisResult<T>>,
{
    redis.execute("quota", operation).await.map_err(|error| {
        if unavailable_error(&error) {
            AppError::NotConfigured("Redis quotas unavailable".into())
        } else {
            super::oops(error)
        }
    })
}

#[async_trait]
impl Quotas for RedisCache {
    async fn limits(&self, connection: &str) -> ApiResult<Limits> {
        let (specific, default): (Option<Vec<u8>>, Option<Vec<u8>>) =
            quota_io(&self.conn, |mut conn| async move {
                redis::cmd("HMGET")
                    .arg(LIMITS_KEY)
                    .arg(connection)
                    .arg("*")
                    .query_async(&mut conn)
                    .await
            })
            .await?;
        let Some(bytes) = specific.or(default) else {
            return Ok(Limits::default());
        };
        let limits: Limits = serde_json::from_slice(&bytes).map_err(super::oops)?;
        limits.validate()?;
        Ok(limits)
    }

    async fn set_limits(&self, connection: &str, limits: &Limits) -> ApiResult<()> {
        limits.validate()?;
        let value = serde_json::to_vec(limits).map_err(super::oops)?;
        quota_io(&self.conn, |mut conn| async move {
            redis::cmd("HSET")
                .arg(LIMITS_KEY)
                .arg(connection)
                .arg(value)
                .query_async(&mut conn)
                .await
        })
        .await
    }

    async fn acquire(
        &self,
        connection: &str,
        uid: &str,
        limits: &Limits,
    ) -> ApiResult<Box<dyn QuotaPermit>> {
        limits.validate()?;
        let resource = if limits.resource_key.is_empty() {
            connection
        } else {
            &limits.resource_key
        };
        let lease = Lease {
            conn: self.conn.clone(),
            slots: [
                key("connection", connection),
                key("user", uid),
                key("resource", resource),
            ],
            circuit: key("circuit", connection),
            token: Uuid::new_v4().simple().to_string(),
            failure_threshold: limits.failure_threshold,
            cooldown_secs: limits.cooldown_secs,
        };
        let mut acquire = ACQUIRE.prepare_invoke();
        for slot in &lease.slots {
            acquire.key(slot);
        }
        acquire
            .key(&lease.circuit)
            .key(key("rate", connection))
            .arg(&lease.token)
            .arg(limits.connection)
            .arg(limits.user)
            .arg(limits.resource)
            .arg(limits.per_second)
            // Leave time for the acquire reply and timeout report before reclaiming the slot.
            .arg(u64::from(limits.timeout_ms) + 2 * IO_TIMEOUT.as_millis() as u64);

        // Redis may commit the script even if the caller drops its future before the reply.
        let mut permit = RedisPermit {
            lease: Some(lease),
            epoch: String::new(),
            runtime: Handle::current(),
        };
        let (retry_after, epoch): (u32, String) = quota_io(&self.conn, |mut conn| async move {
            acquire.invoke_async(&mut conn).await
        })
        .await?;
        if retry_after != 0 {
            permit.lease = None;
            return Err(AppError::RateLimited(retry_after));
        }
        permit.epoch = epoch;
        Ok(Box::new(permit))
    }
}

struct Lease {
    conn: Redis,
    slots: [String; 3],
    circuit: String,
    token: String,
    failure_threshold: u32,
    cooldown_secs: u32,
}

impl Lease {
    async fn release(&mut self, epoch: &str, outcome: QuotaOutcome) {
        let (outcome, retry_after) = match outcome {
            QuotaOutcome::Success => ("success", 0),
            QuotaOutcome::Failed => ("failed", 0),
            QuotaOutcome::Throttled(secs) => ("throttled", secs.max(1)),
            QuotaOutcome::Ignored => ("ignored", 0),
        };
        let mut finish = FINISH.prepare_invoke();
        for slot in &self.slots {
            finish.key(slot);
        }
        finish
            .key(&self.circuit)
            .arg(&self.token)
            .arg(epoch)
            .arg(outcome)
            .arg(retry_after)
            .arg(self.failure_threshold)
            .arg(self.cooldown_secs);
        let _ = quota_io(&self.conn, |mut conn| async move {
            finish.invoke_async::<()>(&mut conn).await
        })
        .await;
    }
}

struct RedisPermit {
    lease: Option<Lease>,
    epoch: String,
    runtime: Handle,
}

#[async_trait]
impl QuotaPermit for RedisPermit {
    async fn finish(mut self: Box<Self>, outcome: QuotaOutcome) {
        if let Some(lease) = &mut self.lease {
            lease.release(&self.epoch, outcome).await;
            self.lease = None;
        }
    }
}

impl Drop for RedisPermit {
    fn drop(&mut self) {
        if let Some(mut lease) = self.lease.take() {
            self.runtime.spawn(async move {
                lease.release("", QuotaOutcome::Ignored).await;
            });
        }
    }
}

#[cfg(test)]
mod tests;
