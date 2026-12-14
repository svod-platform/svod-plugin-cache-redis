# svod-plugin-cache-redis

`CacheRedisPlugin::required()` останавливает запуск без рабочего `REDIS_URL` и добавляет проверку готовности. `CacheRedisPlugin::optional()` позволяет работать без кэша. Выберите один вариант при регистрации модулей продукта.

Разместите `svod-kernel` версии 0.4 рядом с этим репозиторием.
