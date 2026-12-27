use std::time::Duration;

use super::*;

async fn cache() -> anyhow::Result<RedisCache> {
    let conn = Redis::new(crate::Source::direct(&std::env::var("TEST_REDIS_URL")?)?);
    Ok(RedisCache {
        conn,
        allow_degraded: false,
    })
}

fn unique() -> String {
    Uuid::new_v4().simple().to_string()
}

#[tokio::test]
#[ignore = "requires Redis (TEST_REDIS_URL)"]
async fn redis_enforces_global_user_connection_and_shared_resource_caps() -> anyhow::Result<()> {
    let a = cache().await?;
    let b = cache().await?;
    let connection = unique();
    let other_connection = unique();
    let user = unique();
    let other_user = unique();
    let limits = Limits {
        connection: 1,
        user: 1,
        ..Limits::default()
    };
    let permit = a.acquire(&connection, &user, &limits).await?;
    assert!(matches!(
        b.acquire(&other_connection, &user, &limits).await,
        Err(AppError::RateLimited(_))
    ));
    assert!(matches!(
        b.acquire(&connection, &other_user, &limits).await,
        Err(AppError::RateLimited(_))
    ));
    permit.finish(QuotaOutcome::Success).await;
    b.acquire(&connection, &other_user, &limits)
        .await?
        .finish(QuotaOutcome::Ignored)
        .await;

    let limits = Limits {
        resource: 1,
        resource_key: unique(),
        ..Limits::default()
    };
    let (a_result, b_result) = tokio::join!(
        a.acquire(&connection, &user, &limits),
        b.acquire(&other_connection, &other_user, &limits),
    );
    let permit = match (a_result, b_result) {
        (Ok(permit), Err(AppError::RateLimited(_)))
        | (Err(AppError::RateLimited(_)), Ok(permit)) => permit,
        _ => anyhow::bail!("expected one winner for the shared resource"),
    };
    drop(permit);
    let next = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match b.acquire(&other_connection, &other_user, &limits).await {
                Err(AppError::RateLimited(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                result => return result,
            }
        }
    })
    .await??;
    next.finish(QuotaOutcome::Ignored).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis (TEST_REDIS_URL)"]
async fn redis_expires_leases_without_shortening_siblings_and_keeps_rate_after_finish()
-> anyhow::Result<()> {
    let cache = cache().await?;
    let connection = unique();
    let user = unique();
    let slow = Limits {
        timeout_ms: 60_000,
        ..Limits::default()
    };
    let short = Limits {
        timeout_ms: 10,
        ..Limits::default()
    };
    let held = cache.acquire(&connection, &user, &slow).await?;
    let expired = cache.acquire(&connection, &user, &short).await?;
    tokio::time::sleep(2 * IO_TIMEOUT + Duration::from_millis(30)).await;
    let tight = Limits {
        connection: 1,
        ..Limits::default()
    };
    assert!(
        matches!(cache.acquire(&connection, &user, &tight).await, Err(AppError::RateLimited(delay)) if delay > 1)
    );
    held.finish(QuotaOutcome::Ignored).await;
    cache
        .acquire(&connection, &user, &tight)
        .await?
        .finish(QuotaOutcome::Success)
        .await;
    expired.finish(QuotaOutcome::Failed).await;

    let rate = Limits {
        per_second: 1,
        ..Limits::default()
    };
    let connection = unique();
    cache
        .acquire(&connection, &user, &rate)
        .await?
        .finish(QuotaOutcome::Success)
        .await;
    assert!(matches!(
        cache.acquire(&connection, &user, &rate).await,
        Err(AppError::RateLimited(1))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis (TEST_REDIS_URL)"]
async fn redis_opens_circuit_then_allows_only_one_half_open_probe() -> anyhow::Result<()> {
    let a = cache().await?;
    let b = cache().await?;
    let connection = unique();
    let user = unique();
    let limits = Limits {
        failure_threshold: 1,
        cooldown_secs: 1,
        ..Limits::default()
    };
    let stale = a.acquire(&connection, &user, &limits).await?;
    a.acquire(&connection, &user, &limits)
        .await?
        .finish(QuotaOutcome::Failed)
        .await;
    assert!(matches!(
        b.acquire(&connection, &user, &limits).await,
        Err(AppError::RateLimited(1))
    ));
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let (a_result, b_result) = tokio::join!(
        a.acquire(&connection, &user, &limits),
        b.acquire(&connection, &user, &limits),
    );
    let probe = match (a_result, b_result) {
        (Ok(permit), Err(AppError::RateLimited(_)))
        | (Err(AppError::RateLimited(_)), Ok(permit)) => permit,
        _ => anyhow::bail!("expected one half-open probe"),
    };
    probe.finish(QuotaOutcome::Ignored).await;
    b.acquire(&connection, &user, &limits)
        .await?
        .finish(QuotaOutcome::Success)
        .await;
    stale.finish(QuotaOutcome::Failed).await;
    let first = a.acquire(&connection, &user, &limits).await?;
    let second = b.acquire(&connection, &user, &limits).await?;
    first.finish(QuotaOutcome::Throttled(1)).await;
    second.finish(QuotaOutcome::Throttled(3)).await;
    assert!(matches!(
        a.acquire(&connection, &user, &limits).await,
        Err(AppError::RateLimited(3))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis (TEST_REDIS_URL)"]
async fn redis_runtime_overrides_use_platform_fallback_and_reject_invalid_updates()
-> anyhow::Result<()> {
    let a = cache().await?;
    let b = cache().await?;
    let connection = unique();
    let (mut conn, _) = a.conn.socket().await?;
    let previous: Option<Vec<u8>> = redis::cmd("HGET")
        .arg(LIMITS_KEY)
        .arg("*")
        .query_async(&mut conn)
        .await?;

    let platform = Limits {
        per_second: 17,
        ..Limits::default()
    };
    let specific = Limits {
        per_second: 19,
        ..Limits::default()
    };
    let invalid = Limits {
        timeout_ms: 60_001,
        ..Limits::default()
    };
    let result: ApiResult<_> = async {
        a.set_limits("*", &platform).await?;
        let fallback = b.limits(&connection).await?;
        a.set_limits(&connection, &specific).await?;
        let rejected = b.set_limits(&connection, &invalid).await;
        Ok((fallback, b.limits(&connection).await?, rejected))
    }
    .await;

    if let Some(previous) = previous {
        redis::cmd("HSET")
            .arg(LIMITS_KEY)
            .arg("*")
            .arg(previous)
            .query_async::<()>(&mut conn)
            .await?;
    } else {
        redis::cmd("HDEL")
            .arg(LIMITS_KEY)
            .arg("*")
            .query_async::<()>(&mut conn)
            .await?;
    }
    redis::cmd("HDEL")
        .arg(LIMITS_KEY)
        .arg(&connection)
        .query_async::<()>(&mut conn)
        .await?;
    let (fallback, effective, rejected) = result?;
    assert_eq!(fallback.per_second, 17);
    assert_eq!(effective.per_second, 19);
    assert!(matches!(rejected, Err(AppError::BadRequest(_))));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis (TEST_REDIS_URL)"]
async fn redis_reconnects_after_its_socket_is_closed() -> anyhow::Result<()> {
    let a = cache().await?;
    let b = cache().await?;
    let (mut socket, _) = a.conn.socket().await?;
    let (mut admin, _) = b.conn.socket().await?;
    let id: u64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(&mut socket)
        .await?;
    let killed: u32 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("ID")
        .arg(id)
        .query_async(&mut admin)
        .await?;
    assert_eq!(killed, 1);

    let connection = unique();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match a.limits(&connection).await {
                Err(AppError::NotConfigured(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                result => return result,
            }
        }
    })
    .await??;

    let (mut current, _) = a.conn.socket().await?;
    let new_id: u64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(&mut current)
        .await?;
    assert_ne!(id, new_id);
    Ok(())
}
