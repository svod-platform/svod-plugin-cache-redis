# svod-plugin-cache-redis

Redis-backed implementations of the SVOD `Cache` and `Quotas` ports. Add shared cache storage and enforce cross-replica rate, concurrency and circuit-breaker limits without coupling product code to Redis.

## Features

- Expiring cache entries using the kernel's portable cache API.
- Distributed leases for per-connection, per-user and shared-resource concurrency.
- Connection rate limiting and circuit-breaker feedback.
- Direct Redis or primary discovery via Redis Sentinel.
- Optional degraded operation, readiness and operational diagnostics.

## Getting started

This crate is statically linked into an SVOD product. Register it in `Product::plugins()`:

```rust
use svod_kernel::plugin::Plugin;
use svod_plugin_cache_redis::CacheRedisPlugin;

fn plugins() -> Vec<Box<dyn Plugin>> {
    vec![Box::new(CacheRedisPlugin::required())]
}
```

For optional caching, use `CacheRedisPlugin::optional()` instead. Set `REDIS_URL=redis://127.0.0.1:6379/0` for a local development instance.

Consumers use the kernel's `cache::cached` helper rather than calling Redis directly. Quota consumers must explicitly acquire and finish a permit. See the [integration and operations guide](docs/guide.md) for examples, settings, Sentinel and outage behavior.

## Build from source

SVOD crates currently use sibling-directory Cargo path dependencies. Check out compatible source revisions together rather than assuming these modules are distributed as registry packages. This crate uses kernel 0.4.x and Rust edition 2024. The kernel uses svod-tracing 0.1.x.

Install a current stable Rust toolchain (including rustfmt and Clippy), and the native PostgreSQL development library if required by the kernel dependencies. For Debian or Ubuntu: `sudo apt-get install libpq-dev`.

From a new development directory:

```sh
git clone https://github.com/svod-platform/svod-tracing.git
git clone https://github.com/svod-platform/svod-kernel.git
git clone https://github.com/svod-platform/svod-plugin-cache-redis.git
cd svod-plugin-cache-redis
cargo test --all
```

For a product checked out as a sibling directory, add these entries to its `Cargo.toml`:

```toml
[dependencies]
svod-kernel = { version = "0.4", path = "../svod-kernel" }
svod-plugin-cache-redis = { version = "0.3", path = "../svod-plugin-cache-redis" }
```

For development, also run `cargo fmt --all -- --check` and `cargo clippy --all-targets --all-features -- -D warnings`.

See the [SVOD platform overview](https://github.com/svod-platform) for the architecture and complete module list.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
