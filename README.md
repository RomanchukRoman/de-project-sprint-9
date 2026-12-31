# Проект 9 спринта

В репозитории три сервиса: STG, DDS и CDM. Они обрабатывают заказы по цепочке.

## Архитектура

Генератор кладёт сырой заказ в Kafka. STG сохраняет его в PostgreSQL, дополняет данными пользователя, ресторана и категории блюда из Redis и отправляет обогащённый заказ дальше. DDS забирает закрытый заказ, пишет детальный слой и своё сообщение. CDM читает это сообщение и обновляет витрины.

```
заказ из генератора
    → Kafka: stg-service-orders
        → service_stg
            → PostgreSQL, схема stg
            → Redis: пользователь, ресторан, меню
            → Kafka: order-service_orders
                → service_dds
                    → PostgreSQL, схема dds
                    → Kafka: dds-service-orders
                        → service_cdm
                            → PostgreSQL, схема cdm
```

STG пишет в `stg.order_events` через upsert по `object_id`. DDS берёт только заказы со статусом `CLOSED`. В DDS лежат хабы, линки и сателлиты: пользователь, ресторан, заказ, блюдо, категория. В CDM две витрины: сколько раз пользователь заказывал блюдо и сколько заказов было с блюдами категории.

Повторная обработка того же заказа обновляет строку в STG, не создаёт дубли в DDS и не увеличивает счётчики в CDM.

Код сервисов: `solution/service_stg`, `solution/service_dds` и `solution/service_cdm`. SQL таблиц: `sql/`. Helm-чарты лежат рядом с сервисами в `app/`.

## Образы

- STG: [stg_service](https://console.yandex.cloud/folders/b1gjlfc7r0jm3ulj4c6o/container-registry/registries/crpcceseg270ighc16su/overview/stg_service/image)
- DDS: [dds_service](https://console.yandex.cloud/folders/b1gjlfc7r0jm3ulj4c6o/container-registry/registries/crpcceseg270ighc16su/overview/dds_service/image)
- CDM: [cdm_service](https://console.yandex.cloud/folders/b1gjlfc7r0jm3ulj4c6o/container-registry/registries/crpcceseg270ighc16su/overview/cdm_service/image)

## Локальный запуск

```bash
cd solution
cp .env.example .env
# заполнить доступы к Kafka, PostgreSQL и Redis
docker compose up --build
```

Проверка: `http://127.0.0.1:5011/health`, `http://127.0.0.1:5012/health` и `http://127.0.0.1:5013/health`.
