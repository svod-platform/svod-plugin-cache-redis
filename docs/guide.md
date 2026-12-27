# Integration and operations

## Configuration

Set environment variables before constructing the host. An optional provider is not registered if no Redis settings are present; the required provider normally refuses startup when the primary cannot be reached.

| Variable | Meaning |
| --- | --- |
| `REDIS_URL` | Direct Redis connection URL, or credentials, database and TLS settings for a Sentinel-discovered primary. |
| `REDIS_URL_FILE` | Read the URL from a file instead; mutually exclusive with `REDIS_URL`. |
| `REDIS_SENTINEL_URLS` | One to seven comma-separated Sentinel URLs. |
| `REDIS_SENTINEL_URLS_FILE` | File containing the Sentinel URLs instead; mutually exclusive with `REDIS_SENTINEL_URLS`. |
| `REDIS_SENTINEL_MASTER` | Sentinel master name, required when Sentinel URLs are supplied. |
| `REDIS_ALLOW_DEGRADED` | Default false. Allow a configured required provider to start and pass readiness even when Redis is unreachable. Invalid configuration is still an error for a required provider. |

Example for Sentinel discovery:

```sh
export REDIS_SENTINEL_URLS=redis://sentinel-a:26379,redis://sentinel-b:26379
export REDIS_SENTINEL_MASTER=primary
# Optional: set REDIS_URL_FILE to a mounted file containing the data-node URL.
```

The `REDIS_URL` host is not used as the data-node address in Sentinel mode; credentials, database and TLS settings are taken from this template. Sentinel mode accepts a TCP data-node URL with certificate verification when TLS is used. Use a protected network, authenticated Redis ACLs and TLS where required. Do not put credential-bearing URLs in repositories or logs.

## Cache integration

The port stores byte values and always takes a TTL in seconds. Use `cached` for optional, typed JSON caching:

```rust
use svod_kernel::{AppState, cache::cached, error::ApiResult};

async fn greeting(state: &AppState) -> ApiResult<String> {
    cached(state, "example:greeting", 60, || async {
        Ok("hello".to_string())
    }).await
}
```

On an absent provider, read error or invalid cached JSON, this helper recomputes. A failed cache write is logged without failing the caller. Direct calls to `Cache::get`, `set` and `delete` do return errors, so handle them explicitly. Redis keys use `cache:` plus the caller's key, and TTLs are clamped to at least one second. Include a product or tenant prefix in the caller's key; the plugin itself does not isolate multiple products that share the same logical Redis database. Do not use the cache as a system of record or assume concurrent cache misses are coalesced.

## Quotas

The `Quotas` port is separate from caching. Look up limits for a stable connection identifier, acquire capacity for the authenticated immutable user ID, then report the outcome.

```rust
use svod_kernel::{cache::{QuotaOutcome, Quotas}, error::ApiResult};

async fn example(quotas: &dyn Quotas, uid: &str) -> ApiResult<()> {
    let limits = quotas.limits("example-service").await?;
    let permit = quotas.acquire("example-service", uid, &limits).await?;
    // Perform the bounded external operation here.
    permit.finish(QuotaOutcome::Success).await;
    Ok(())
}
```

The example shows the success path only. Finish with `Failed` for a failed operation, `Throttled(seconds)` for an upstream rate limit, or `Ignored` when no result should affect circuit state. Dropping a permit attempts best-effort release without recording success or failure; leases also expire. Bound the actual operation to `timeout_ms` in the caller, because acquiring a lease does not time out your future automatically.

The `Limits` values are stored through `Quotas::set_limits`. Reads prefer a connection-specific value, then the wildcard connection `*`, then the kernel defaults:

| Field | Default | Meaning |
| --- | ---: | --- |
| `connection` | 8 | Concurrent leases for a connection. |
| `user` | 4 | Concurrent leases per UID across connections. |
| `resource` | 16 | Concurrent leases for a shared resource. |
| `per_second` | 50 | Connection acquisitions per rolling second. |
| `timeout_ms` | 5000 | Intended operation timeout; the lease adds a 2-second I/O margin. |
| `failure_threshold` | 5 | Failures before opening the connection circuit. |
| `cooldown_secs` | 30 | Circuit cooldown. |
| `resource_key` | empty | Defaults to the connection; use a common key to share resource capacity. |
| `queue` | 16 | Tracked-job connection capacity for callers using the job policy. |
| `job_timeout_secs` | 86400 | Tracked-job deadline for callers using the job policy. |
| `attempts` | 4 | Tracked-job maximum attempts for callers using the job policy. |

The last three job limits are not enforced by the Redis acquisition script. They are intended for the application to translate into a job policy when submitting tracked work.

The Lua scripts use Redis server time and update slots atomically at the primary. A rate count remains for its one-second window even after the lease is released. After a cooldown a probe acquisition can test the connection. The circuit uses epochs to avoid stale completions undoing a newer state.

On quota denial, callers receive `AppError::RateLimited` with a retry delay. On an unavailable Redis primary, quota operations return `NotConfigured`; do not bypass the quota by treating missing capacity as success. This is intentionally different from cached computation.

## Readiness and operation

- Cache and quotas share a multiplexed connection. The operation has an outer one-second timeout. Sentinel primary checks are refreshed after three seconds; connection failures can lead to rediscovery and a 250 ms reconnect backoff. Failed operations are not blindly replayed.
- Required mode adds a readiness probe; degraded mode permits readiness despite a failed Redis ping. Optional mode does not gate readiness.
- If configured, the provider registers a named operational probe `cache-redis`, with ping timing and degraded-mode flag. It includes selected `INFO` counters when ACLs permit them. Use [svod-plugin-observability](https://github.com/svod-platform/svod-plugin-observability) to inspect these checks.
- Use ACLs covering cache commands, the quota hash/sorted-set operations and script execution. `INFO` is optional. Do not evict live quota keys or flush the database; isolate workloads needing different Redis eviction policies.
- Discovery is for a single primary, not a Redis Cluster sharding strategy. Replication failover is not a guarantee of zero lost writes.

## Tests

Run `cargo test --all` after cloning the kernel and tracing dependencies as siblings (see the [README](../README.md)). A disposable Redis instance is needed for ignored integration tests:

```sh
TEST_REDIS_URL=redis://127.0.0.1:6379/0 cargo test -- --ignored
```

These tests exercise shared leases, expiration, rate limiting and circuit behavior. Do not point them at production Redis.

Code: [plugin and cache](../src/lib.rs), [connection management](../src/connection.rs), [quota provider](../src/quota.rs), [acquisition](../src/acquire.lua) and [completion](../src/finish.lua).
