# yandex-kafka-sprint-4

## Запуск и проверка

Чтобы запустить приложение нужно выполнить

```
docker compose up -d
```

Затем нужно выполнить запрос PUT http://localhost:8083/connectors/pg-connector/config и передать в боди [pg-connector.json](./pg-connector.json)

Нужно проверить, что все работает по урлу http://localhost:8083/connectors/pg-connector/status

Так же можно увидеть в графане: http://localhost:3000/d/kafka-connect-overview-0/kafka-connect-overview-0?orgId=1&var-instance=kafka-connect:9876&from=now-1h&to=now&var-connector=pg-connector

Затем нужно зайти в под `app` и посмотреть логи

## Компоненты
- postgres - БД для хранения значений
- pgadmin - веб инструмент для работы с БД через UI
- kafka-broker - инстанс кафки
- kafka-ui - веб инструмент для работы с кафкой через UI
- kafka-connect - инстанс kafka-connect, после настройки будет подклчюен к postgres и kafka-broker
- prometheus - приложение, которое собирает метрики. Настроен для сбора данных их kafka-connect
- grafana - приложение для просмотра графиков по метрикам. Пользуется prometheus как источником данных
- app - go приложение для отображения появивишхся сообщений в топиках `marketplace.public.orders` и `marketplace.public.users`

## Настройки коннектора дибизиум

```javascript
{
    // используемые тип коннектора
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",

    // database.*** - строка подключения к БД
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "admin",
    "database.password": "admin",
    "database.dbname": "marketplace",

    // по каким таблицы нужно отслеживать изменения
    "table.include.list": "public.users,public.orders",

    // преобразование для получения записей без Debezium envelope
    "transforms": "unwrap",

    // Тип unwrap 
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",

    // не удалять "tombstone" сообщения (сообщения об удалении)
    "transforms.unwrap.drop.tombstones": "false",

    // как обрабатывать удаление записей: переписывать их в сообщения вместо tombstone
    "transforms.unwrap.delete.handling.mode": "rewrite",

    // префикс для Kafka-топиков, создаваемых Debezium
    "topic.prefix": "marketplace",

    // разрешить создание топиков дебизиумом
    "topic.creation.enable": "true",

    // фактор репликации топиков (-1 = использовать значение брокера по умолчанию)
    "topic.creation.default.replication.factor": "-1",

    // количество партиций топика (-1 = использовать значение брокера по умолчанию)
    "topic.creation.default.partitions": "-1",

    // какие операции игнорировать
    "skipped.operations": "none",

    // Плагин логирования изменений PostgreSQL
    "plugin.name": "pgoutput"
}
```