# svod-plugin-cache-redis

`CacheRedisPlugin::required()` stops startup if `REDIS_URL` is not working and adds a readiness check. `CacheRedisPlugin::optional()` allows operation without a cache. Choose one option when registering the application modules.

Place `svod-kernel` version 0.4 alongside this repository.
