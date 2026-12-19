# Лабораторная № 2 · Продажи зоотоваров в Apache Spark

[Запросы для демонстрации](checks/)

Две задачи PySpark работают в режиме `local[2]` в контейнере. Первая строит звезду в PostgreSQL, вторая считает шесть витрин в Spark SQL и выгружает их в ClickHouse, Cassandra, Neo4j, MongoDB и Valkey. Все сервисы доступны только на локальном компьютере.

## Запуск

Нужны работающий Docker с Linux-контейнерами и Compose v2 с поддержкой `--wait`. Для скрипта запуска нужен Python 3.9+ без дополнительных пакетов. Первый запуск скачивает образы, библиотеки Python и PostgreSQL JDBC. Команды выполняются из корня проекта.

```powershell
python run.py --sequential
```

Скрипт собирает образ, ждёт готовности PostgreSQL, строит звезду, запускает остальные базы, рассчитывает витрины и проверяет каждую из 30 выгрузок. Признак успеха — `All requested reports verified.` Для Docker Desktop с 8 ГБ памяти и другими запущенными проектами рекомендуется поочерёдный режим. После него PostgreSQL и ClickHouse остаются доступны. Для просмотра всех результатов одновременно выполните `docker compose --profile bonus up -d --wait`. Повторный расчёт при этом не нужен.

| Команда | Что запускает |
|---|---|
| `python run.py` | Все базы одновременно. Spark рассчитывает витрины один раз для всех получателей. Базы остаются запущенными |
| `python run.py --core` | PostgreSQL, Spark и ClickHouse |
| `python run.py --sequential` | Обязательная часть и все четыре бонусные БД по очереди. Каждая бонусная БД останавливается после проверки, данные остаются в томах |
| `docker compose --profile bonus ps` | Состояние сервисов |
| `docker compose --profile bonus down` | Остановка и удаление контейнеров проекта с сохранением томов |

### По шагам без Python на хосте

```powershell
docker compose build spark
docker compose up -d --wait postgres
docker compose run --rm -T spark /app/star.py
docker compose --profile bonus up -d --wait
docker compose run --rm -T spark /app/reports.py all
docker compose run --rm -T --entrypoint python3 spark /app/verify.py all
```

Для отдельной базы замените четвёртую команду, например, на `docker compose up -d --wait cassandra`, а `all` в двух последних — на `cassandra`. Допустимы также `clickhouse`, `mongodb`, `valkey`, `neo4j` и список имён через пробел. Без аргументов выбирается ClickHouse.

При первом старте PostgreSQL выполняет [init.sql](sql/init.sql). Каждый из десяти CSV читается через COPY с проверкой заголовка и 1 000 записей. Существующий том при перезапуске сохраняется. Повторный запуск джоб заменяет расчёты, поэтому запускать две копии одновременно не следует. Команда `docker compose --profile bonus down -v` **удаляет все данные лабораторной из томов**. Она нужна только для полного сброса, например после замены CSV. Исходные файлы подключены только для чтения.

## Схема и расчёты

```mermaid
flowchart LR
    csv[10 CSV] -->|COPY| raw[(public.mock_data)]
    raw -->|Spark JDBC| fact[(star.fact_sales)]
    customer[dim_customer] --> fact
    seller[dim_seller] --> fact
    store[dim_store] --> fact
    supplier[dim_supplier] --> fact
    product[dim_product] --> fact
    variant[dim_variant] --> fact
    date[dim_date] --> fact
    fact -->|JOIN с измерениями| marts[Spark SQL]
    marts --> ch[(ClickHouse)]
    marts --> ca[(Cassandra)]
    marts --> ne[(Neo4j)]
    marts --> mo[(MongoDB)]
    marts --> va[(Valkey)]
```

- [star.py](spark/star.py) создаёт измерения, числовые ключи и таблицу фактов с внешними ключами. Одна строка факта соответствует одной продаже. Исходная строка определяется парой `source_file, id`. Публикация схемы происходит в транзакции после [сверки со входом](sql/check_star.sql).
- [reports.py](spark/reports.py) читает звезду через JDBC и выполняет [соединение](sql/sales.sql). Для нескольких уровней агрегации в одной таблице применяются `GROUPING SETS`. Метка `grain` задаёт уровень. **Перед суммированием выберите один уровень**, иначе одна продажа попадёт в итог несколько раз.
- [sinks.py](spark/sinks.py) получает готовые агрегаты на драйвере Spark. Это рассчитано на учебные 10 000 продаж. Для больших объёмов потребуются распределённая запись по партициям и другой способ генерации ключей.
- Ключ строки в каждой витрине — `(grain, row_id)`. Нумерация начинается с 1. В рейтингах при равенстве основной метрики используется сортировка по названию или email. В витрине качества одинаковым значениям даётся одинаковый ранг.

| Таблица | Уровни grain | Что смотреть |
|---|---|---|
| [products](sql/products.sql) | product, category | `sales_rank <= 10`, выручка категорий, рейтинг и отзывы |
| [customers](sql/customers.sql) | customer, country | `revenue_rank <= 10`, число клиентов в стране, средний чек |
| [periods](sql/periods.sql) | month, year | Выручка, предыдущий период, разница, рост в %, средний чек |
| [stores](sql/stores.sql) | store, country, city | `revenue_rank <= 5`, продажи по странам и городам, чек |
| [suppliers](sql/suppliers.sql) | supplier, country | `revenue_rank <= 5`, средняя цена, продажи по странам |
| [quality](sql/quality.sql) | product | Лучший и худший рейтинг, максимум отзывов, корреляция Пирсона |

## Подключение с хоста

Адрес — `127.0.0.1`. Учебные пароли предназначены для локального запуска.

| База | Порт | Доступ и организация |
|---|---|---|
| PostgreSQL | 15432 | `lab / lab`, БД `sales`, схемы `public` и `star` |
| ClickHouse | 18123 HTTP, 19000 TCP | `lab / lab`, БД `sales`, шесть таблиц MergeTree |
| Cassandra | 19042 | keyspace `sales`, раздел по `grain`, сортировка по `row_id` |
| MongoDB | 27027 | БД `sales`, шесть коллекций |
| Neo4j | 17474 HTTP, 17687 Bolt | `neo4j / labpassword`, метка SalesReport и метка витрины, связь HAS_QUALITY |
| Valkey | 16379 | шесть хешей `sales:<витрина>`, поля `<grain>:<row_id>`, значение JSON |

## Проверка

Сразу после записи Spark-приложение читает все строки из целевой базы и сверяет поля с результатами Spark. Отдельный [verify.py](spark/verify.py) независимо вычисляет эталон из `public.mock_data` средствами PostgreSQL и сравнивает его с результатами каждой БД. Скрипт проверки можно повторять без перезаписи данных.

В контрольном запуске на десяти исходных CSV каждая из пяти баз прошла все шесть проверок. В каждой хранится 23 539 строк с учётом разных уровней группировки.

| Витрина | Число строк | Состав |
|---|---:|---|
| products | 1 152 | 1 149 товаров и 3 категории |
| customers | 10 204 | 10 000 клиентов и 204 страны |
| periods | 13 | 12 месяцев и 1 год |
| stores | 10 435 | 383 магазина, 9 852 пары «страна, город» и 200 стран |
| suppliers | 586 | 383 поставщика и 203 страны |
| quality | 1 149 | По одной строке на товар |

Примеры для PowerShell. Для бонусных сервисов укажите профиль, если они остановлены, и сначала запустите их через `docker compose --profile bonus up -d --wait`.

```powershell
Get-Content checks/postgres.sql | docker compose exec -T postgres psql -U lab sales -v ON_ERROR_STOP=1
Get-Content checks/clickhouse.sql | docker compose exec -T clickhouse clickhouse-client --user lab --password lab --multiquery
Get-Content checks/cassandra.cql | docker compose exec -T cassandra cqlsh
Get-Content checks/neo4j.cypher | docker compose exec -T neo4j cypher-shell -u neo4j -p labpassword
Get-Content checks/mongo.js -Raw | docker compose exec -T mongodb mongosh --quiet --file /dev/stdin
Get-Content checks/valkey.txt | docker compose exec -T valkey valkey-cli
```

В [clickhouse.sql](checks/clickhouse.sql) приведены все 18 запросов. Часть из них выводит тысячи строк. Для короткой демонстрации в DBeaver можно выбрать отдельный запрос и добавить `LIMIT 10`.
