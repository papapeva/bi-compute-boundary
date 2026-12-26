---
cssclasses:
  - gost
---
# Заключение

В рамках выпускной квалификационной работы разработана и экспериментально проверена на однохостовом контейнерном стенде с равными вычислительными квотами SQL-движков (4 ядра CPU и 4 ГБ ОЗУ) инженерная методика выбора конфигурации размещения и синхронизации BI-витрин в открытом аналитическом стеке (`Apache Iceberg`, `Apache Spark`, `Trino`, `ClickHouse`).

Основные результаты исследования заключаются в следующем:

1. **Формализована модель пяти конфигураций открытого стека и поревизионный аппарат контроля:** на основе сопоставления работ по стоимостному отбору представлений [27, 28], полисторному размещению [29], форматам Lakehouse [1–4] и теории IVM [9, 10] в едином пространстве альтернатив объединены прямое чтение таблиц Lakehouse (`1`), локальная колоночная витрина с прямым потоком и дедупликацией при чтении (`2а`) либо атомарной подменой партиций (`2б`), а также встроенный предрасчёт на триггерных материализованных представлениях (`3а`) либо периодической пересборке из ядра (`3б`). Строго разграничены параллелизм $N_{\text{conc}}$, интенсивность потока $\lambda_{\text{req}}$ и пропускная способность $X_{\text{tput}}$; введена задержка доставки ревизии $D_{\text{pipe}}(L, r)$ без повторного учёта интервала ожидания и многомерная сверка относительно независимого эталона ревизии.
2. **Разработана двухэтапная калибровочная методика $L^*(W)$ и выведены аналитические точки окупаемости:** дано операциональное определение удельной вычислительной работы запроса $u_{\text{query}}(L)$, расширена модель фонового обслуживания $U_{\text{maint}}$ за счёт учёта потоковой вставки и фоновых слияний, уточнена размерность оценки физического объёма агрегатов $\widehat{S}_{\text{agg}}$ (экспериментально проверенная с ошибкой `3,42%`), сформулирована двухрежимная модель экстраполяции квантилей $\widehat{T}_q(L, N_{\text{conc}})$ по закону Литтла и получены замкнутые выражения для порогов безубыточности $Q^*(L_1 \to L_2;\, k_{\text{part}})$.
3. **Проведена серия многократных рандомизированных экспериментов на синтетическом наборе из 15 млн событий (30 суток):**
   - устранение транспортного порога проброса портов хостовой ОС (~44 мс) путём переноса генератора нагрузки во внутреннюю сеть Docker снизило задержку `SELECT 1` до `1,04 мс` (ClickHouse) и `15,28 мс` (Trino), а физическая сортировка Iceberg Parquet обеспечила сопоставимое с ClickHouse отсечение данных (`92,0%` против `93,4%`);
   - на Архетипе B установлен фактический предел параллелизма Trino при ограничении $T_{0{,}95} \le 2\text{ с}$ ($N_{\text{conc}}^{\max}(1) \in [64, 80]$, нарушение до `2383 мс` при $c=96$; в открытой модели при $\lambda_{\text{req}} = 40\text{ запр./с}$ наблюдается лавинообразный рост очереди), тогда как ClickHouse удержал `914,8 мс` при $c=128$ и `9,5 мс` в открытой модели при $\lambda_{\text{req}} = 180\text{ запр./с}$;
   - **опровергнуты универсальные гипотезы H3.1–H3.3 о безусловном преимуществе предварительной агрегации:** полный двумерный факторный эксперимент 5×3 выявил зависимость эффекта от селективности $s$ и класса агрегатного состояния — для скалярных аддитивных `COUNT+SUM` Уровень 3 быстрее Уровня 2 на всём диапазоне (от `3,76×` при $s=0{,}35\%$ до `33,59×` по QPS и `20,51×` по $T_{0{,}99}$ при $s=100\%$), для резервуарных `quantilesState` граница паритета $K = 1$ проходит при $s^* \approx 35\text{–}40\%$, а для адаптивной выборки `uniqState` — лишь при $s^* \approx 75\text{–}85\%$ (на узком срезе C1 Уровень 3 уступил не только Уровню 2 в `5,2×`, но и отсортированному Iceberg/Trino).
4. **Количественно оценена стоимость корректности и фоновой конкуренции:** независимая многомерная сверка по всем 12 СЦ подтвердила искажения на прямом потоке (`+50 000` строк в `3а`, `+258 823` в `2а` без `FINAL`) и строгое $\Delta = 0$ по проверенным точным показателям в `1`, `2а FINAL`, `2б` и `3б`. Изолированное сравнение при едином ключе сортировки `(sc_id, shipment_id)` показало, что применение `FINAL` на неслитых частях увеличивает $T_{0{,}95}$ в `3,78×` и $u_{\text{query}}$ в `3,92×` относительно `2б`. Линейная регрессия длительности пересборки подтвердила наклон `0,665 с/парт.` для `2б` ($R^2 = 0{,}9997$) и `2,852 с/парт.` для `3б` ($R^2 = 0{,}9998$), а измерение сквозной задержки $D_{\text{pipe}}$ дало от `0,068 с` (`2а`) до `2,784 с` (`3б`, $k=1$). При межпартиционных переносах ($\mu_{\text{cross}} = 1$) последовательный `REPLACE PARTITION` вызвал аномалии в `28,3%` параллельных чтений, тогда как `EXCHANGE TABLES` полностью их исключил (`0/268`).
5. **Выполнена валидация методики на 36 контрольных профилях нагрузки:** рассчитаны аналитические точки окупаемости (например, переход `2а FINAL → 2б` при $\Delta t_{\text{sync}} = 10\text{ мин}$ окупается от `204,5 тыс. запр./мес` при $k=1$ до `6,37 млн запр./мес` при $k=30$). При медианной ошибке одноточечной экстраполяции $p95$ `24,16%` (что вызвало 3 пограничных расхождения на жёстких ограничениях $p99$ из 36 профилей) предложенная процедура обеспечила долю нарушений SLA `8,33%` и средний перерасход `0,37%`, превзойдя простую эвристику без стоимостной модели (`19,44%` нарушений SLA и `174,74%` среднего перерасхода).

**Ограничения применимости и направления развития.** Полученные численные коэффициенты и пороги $Q^*$ относятся к однохостовой контейнерной конфигурации исследуемых версий СУБД и режиму прогретого рабочего набора в оперативной памяти (15 млн записей, единая предметная модель). Применение методики в производственных многоузловых кластерах и на терабайтных объёмах с доминированием холодного дискового ввода-вывода требует повторного снятия калибровочных коэффициентов в опорной точке $N_0$ на целевой инфраструктуре, а при попадании прогноза в пограничную зону $\pm 30\%$ от $\text{SLA}_q$ — прямого контрольного замера. Перспективными направлениями развития являются многоузловая кластерная верификация, автоматическое переключение конфигураций при дрейфе профиля запросов и включение в сравнение гибридных MPP-движков поверх Iceberg.

---

# Список источников

### Рецензируемые научные публикации

1. Armbrust M., Das T., Sun L., Yavuz B., Zhu S., Murthy M., Torres J., van Hovell H., Ionescu A., Łuszczak A., Świtakowski M., Szafrański M., Li X., Ueshin T., Mokhtar M., Boncz P., Ghodsi A., Paranjpye S., Senster P., Xin R., Zaharia M. Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores // Proceedings of the VLDB Endowment (PVLDB). — 2020. — Vol. 13, No. 12. — P. 3411–3424. — DOI: 10.14778/3415478.3415560.
2. Armbrust M., Ghodsi A., Xin R., Zaharia M. Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics // Proceedings of the 11th Conference on Innovative Data Systems Research (CIDR). — 2021. — URL: https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf (дата обращения: 23.12.2026).
3. Camacho-Rodríguez J., Agrawal A., Gruenheid A., Gosalia A., Petculescu C., Aguilar-Saborit J., Floratou A., Curino C., Ramakrishnan R. LST-Bench: Benchmarking Log-Structured Tables in the Cloud // Proceedings of the ACM on Management of Data (SIGMOD). — 2024. — Vol. 2, No. 1. — Art. 56. — DOI: 10.1145/3639311.
5. Sethi R., Traverso M., Sundstrom D., Phillips D., Xie W., Sun Y., Yegitbasi N., Jin H., Hwang E., Shingte N., Berner C. Presto: SQL on Everything // IEEE 35th International Conference on Data Engineering (ICDE). — 2019. — P. 1802–1813. — DOI: 10.1109/ICDE.2019.00196.
6. Schulze R., Schreiber T., Yatsishin I., Dahimene R., Milovidov A. ClickHouse — Lightning Fast Analytics for Everyone // Proceedings of the VLDB Endowment (PVLDB). — 2024. — Vol. 17, No. 12. — P. 3731–3744. — DOI: 10.14778/3685800.3685802.
7. Lamb A., Fuller M., Varadarajan R., Tran N., Vandiver B., Doshi L., Bear C. The Vertica Analytic Database: C-Store 7 Years Later // Proceedings of the VLDB Endowment (PVLDB). — 2012. — Vol. 5, No. 12. — P. 1790–1801. — DOI: 10.14778/2367502.2367518.
8. Lyu Z., Zhang H. H., Xiong G., Wang H., Guo G., Chen J., Praveen A., Yang Y. et al. Greenplum: A Hybrid Database for Transactional and Analytical Workloads // Proceedings of the 2021 International Conference on Management of Data (ACM SIGMOD '21). — 2021. — P. 2530–2542. — DOI: 10.1145/3448016.3457562.
9. Agiwal A., Lai K., Manoharan G. N. B., Roy I., Sankaranarayanan J., Zhang H., Zou T. et al. Napa: Powering Scalable Data Warehousing with Robust Query Performance at Google // Proceedings of the VLDB Endowment (PVLDB). — 2021. — Vol. 14, No. 12. — P. 2986–2997. — DOI: 10.14778/3476311.3476377.
10. Budiu M., Chajed T., McSherry F., Ryzhyk L., Tannen V. DBSP: Automatic Incremental View Maintenance for Rich Query Languages // Proceedings of the VLDB Endowment (PVLDB). — 2023. — Vol. 16, No. 7. — P. 1601–1614. — DOI: 10.14778/3587136.3587137.
11. Tardío R., Maté A., Trujillo J. C. A New Big Data Benchmark for OLAP Cube Design Using Data Pre-Aggregation Techniques // Applied Sciences. — 2020. — Vol. 10, Issue 23. — Art. 8674. — DOI: 10.3390/app10238674.
12. Im J.-F., Gopalakrishna K., Subramaniam S., Shrivastava M., Tumbde A., Jiang X., Dai J., Lee S., Pawar N., Li J., Arumugam R. Pinot: Realtime OLAP for 530 Million Users // Proceedings of the 2018 International Conference on Management of Data (ACM SIGMOD '18). — 2018. — P. 583–594. — DOI: 10.1145/3183713.3190661.
27. Harinarayan V., Rajaraman A., Ullman J. D. Implementing Data Cubes Efficiently // Proceedings of the 1996 ACM SIGMOD International Conference on Management of Data (SIGMOD '96). — 1996. — P. 205–216. — DOI: 10.1145/233269.233333.
28. Agrawal S., Chaudhuri S., Narasayya V. R. Automated Selection of Materialized Views and Indexes in SQL Databases // Proceedings of the 26th International Conference on Very Large Data Bases (VLDB '00). — Cairo, 2000. — P. 496–505. — URL: http://www.vldb.org/conf/2000/P496.pdf (дата обращения: 23.12.2026).
29. Duggan J., Elmore A. J., Stonebraker M., Balazinska M., Howe B., Kepner J., Madden S., Maier D., Mattson T., Zdonik S. B. The BigDAWG Polystore System // ACM SIGMOD Record. — 2015. — Vol. 44, No. 2. — P. 11–16. — DOI: 10.1145/2814710.2814713.

### Исследовательские препринты, техническая документация и отраслевые публикации

4. Cutura J., Prakash S. Smart Compaction: Predicting Compaction Utility from Lakehouse Table Metadata [Электронный ресурс, исследовательский препринт] // arXiv. — 2026. — arXiv:2608.08639. — URL: https://arxiv.org/abs/2608.08639 (дата обращения: 23.12.2026).
13. Use Cube Planner [Электронный ресурс] // Apache Kylin Official Documentation. — 2023. — URL: https://kylin.apache.org/docs/howto/howto_use_cube_planner.html (дата обращения: 23.12.2026).
14. ClickBench: a Benchmark for Analytical DBMS [Электронный ресурс] // ClickHouse, Inc. — 2024. — URL: https://benchmark.clickhouse.com/ (дата обращения: 23.12.2026).
15. Does Apache Iceberg Actually Save You Money? [Электронный ресурс, инженерный обзор] // BigData Boutique Blog. — 2026. — URL: https://bigdataboutique.com/blog/does-apache-iceberg-actually-save-you-money (дата обращения: 23.12.2026).
16. Рейман Д. Trino в Авито два года спустя: от движка к полноценной экосистеме [Электронный ресурс] // Блог компании AvitoTech на Хабре. — 2025. — URL: https://habr.com/ru/companies/avito/articles/873324/ (дата обращения: 23.12.2026).
17. Наумов А. От DWH на Greenplum к Data Lakehouse: опыт миграции дата-платформы от Лемана Тех [Электронный ресурс] // Блог компании «Лемана Тех» на Хабре. — 2024. — URL: https://habr.com/ru/companies/lemanatech/articles/861730/ (дата обращения: 23.12.2026).
18. Shekhawat V., Fisher A., Andrews M. From BigQuery to Lakehouse: How We Built a Petabyte-Scale Data Analytics Platform [Электронный ресурс] // TRM Labs Engineering Blog. — 2025. — URL: https://www.trmlabs.com/resources/blog/from-bigquery-to-lakehouse-how-we-built-a-petabyte-scale-data-analytics-platform (дата обращения: 23.12.2026).
19. Bhagavathula G. Maximizing Cost Efficiency in Data Analytics with Trino and Iceberg [Электронный ресурс, доклад] // Trino Summit 2024 (Trino Software Foundation). — 2024. — URL: https://trino.io/blog/2024/12/12/trino-summit-2024-recap (дата обращения: 23.12.2026).
20. 17 мгновений миграции DWH X5 Group [Электронный ресурс] // Корпоративный блог X5 Tech на Хабре. — 18.01.2024. — URL: https://habr.com/ru/companies/x5tech/articles/788226/ (дата обращения: 23.12.2026).
21. Как эволюционировала платформа управления данными в Яндекс Go [Электронный ресурс] // Корпоративный блог Яндекса на Хабре. — 2024. — URL: https://habr.com/ru/companies/yandex/articles/822837/ (дата обращения: 23.12.2026).
22. Вилков Е. Проверяем популярные движки вычислений на задаче BI-доступа с помощью теста ClickBench [Электронный ресурс, коммерческое тестирование] // Блог компании Data Sapience на Хабре. — 19.12.2025. — URL: https://habr.com/ru/companies/datasapience/articles/980174/ (дата обращения: 23.12.2026).
23. Morrison W., Su A., Yoo J. Many Clusters and Only One Gateway [Электронный ресурс, доклад] // Trino Summit 2023 (Trino Software Foundation). — 2023. — URL: https://trino.io/blog/2023/12/15/trino-summit-2023-recap (дата обращения: 23.12.2026).
24. Herre J. Trouble Will Find You: How Cloudflare Uses ClickHouse to Scale Analytics at Quadrillion-Row Scale [Электронный ресурс] // ClickHouse Official Blog. — 18.02.2026. — URL: https://clickhouse.com/blog/cloudflare-clickhouse-quadrillion-row-scale (дата обращения: 23.12.2026).
25. Fresha Case Study: Real-Time Operational Analytics and Hot/Cold Tiering with StarRocks and Apache Iceberg [Электронный ресурс, вендорский кейс] // PhoenixData Case Studies. — 2025. — URL: https://www.phoenixdata.ai/case-studies/fresha (дата обращения: 23.12.2026).
26. DiDi Monitoring and Alarm System (MAS): Consolidating Presto, Apache Druid and ClickHouse onto StarRocks [Электронный ресурс, вендорский кейс] // StarRocks Official Blog. — 2023. — URL: https://www.starrocks.io/blog/didi-starrocks-mas (дата обращения: 23.12.2026).

---

# Приложения

## Приложение А. Материалы для воспроизведения экспериментального стенда, DDL и SQL-шаблоны

### А.1. Спецификация контейнерного окружения (`config/docker-compose.yml`)

Эксперименты проведены во внутренней мостовой сети Docker с жёстким ограничением квот `cpus` и `mem_limit` и зафиксированными контрольными суммами образов:
- **`bench-clickhouse`:** `ClickHouse Server 26.11.17.11 (official build)` (`sha256:2a9d1396...`), `cpus: "4.0"`, `mem_limit: 4g`, БД `bench` (`ENGINE = Atomic`), `ulimits.nofile: 262144`.
- **`bench-trino`:** `Trino 484` (`sha256:0d22d9d4...`), `cpus: "4.0"`, `mem_limit: 4g`, коннектор `iceberg` поверх REST-каталога и S3.
- **`bench-minio`:** S3-совместимое объектное хранилище `pgsty/silo` (`sha256:03a0c8c4...`), `cpus: "1.0"`, `mem_limit: 1g`, корзина `s3://warehouse/`.
- **`bench-iceberg-rest`:** каталог метаданных `tabulario/iceberg-rest` (`sha256:3b7d31bd...`), `cpus: "0.5"`, `mem_limit: 512m`.
- **`bench-spark`:** `Apache Spark 3.5.5` на `OpenJDK 17.0.14` (`tabulario/spark-iceberg`, `sha256:790a72e7...`), `cpus: "4.0"`, `mem_limit: 6g` (профиль `etl`, останавливается перед нагрузочными сериями).
- **`bench-runner`:** изолированный генератор нагрузки и модуль сверки внутри сети контейнеров (`Python 3.10`, `clickhouse-connect`, `trino`, `numpy`, `pyarrow`), `cpus: "4.0"`, `mem_limit: 4g`.

### А.2. DDL-спецификации таблиц и материализованного представления (`benchmarks/ddl/clickhouse.sql`)

```sql
CREATE DATABASE IF NOT EXISTS bench ENGINE = Atomic;

CREATE TABLE bench.cargo_movements (
    event_id UInt64, shipment_id UInt64,
    event_ts DateTime64(3, 'UTC'), event_date Date,
    sc_id UInt16, zone_id UInt16, shift_id UInt16,
    flow_type LowCardinality(String), pvz_id UInt64,
    operation_type LowCardinality(String),
    lead_time_sec UInt32, weight_kg Float64, batch_id UInt64
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (sc_id, zone_id, flow_type, event_date, event_ts, shipment_id);

-- Уровень 2а (изолированная проверка FINAL при едином ключе сортировки с 2б)
CREATE TABLE bench.shipment_state_samekey (
    shipment_id UInt64, sc_id UInt16, pvz_id UInt64,
    flow_type LowCardinality(String), current_status LowCardinality(String),
    is_misrouted UInt8, is_lost UInt8, is_deleted UInt8 DEFAULT 0,
    total_weight_kg Float64, created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC'), batch_id UInt64
) ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (sc_id, shipment_id);

-- Уровень 2а (несогласованный с фильтром ключ сортировки для строки 8 табл. 2.8)
CREATE TABLE bench.shipment_state AS bench.shipment_state_samekey
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY shipment_id;

-- Уровень 2б (очищенная витрина с подменой партиций REPLACE PARTITION / EXCHANGE TABLES)
CREATE TABLE bench.shipment_state_2b AS bench.shipment_state_samekey
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (sc_id, shipment_id);

-- Уровень 3а / 3б: таблица состояний AggregatingMergeTree и триггерное представление MV
CREATE TABLE bench.agg_daily_sc_zone (
    event_date Date, sc_id UInt16, zone_id UInt16,
    shift_id UInt16, flow_type LowCardinality(String),
    events_cnt AggregateFunction(count, UInt64),
    unique_shipments AggregateFunction(uniq, UInt64),
    lead_time_quantiles AggregateFunction(quantiles(0.5, 0.95), UInt32),
    total_weight_kg AggregateFunction(sum, Float64)
) ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (sc_id, zone_id, event_date, shift_id, flow_type);

CREATE MATERIALIZED VIEW bench.mv_agg_daily_sc_zone TO bench.agg_daily_sc_zone AS
SELECT
    event_date, sc_id, zone_id, shift_id, flow_type,
    countState(event_id) AS events_cnt,
    uniqState(shipment_id) AS unique_shipments,
    quantilesState(0.5, 0.95)(lead_time_sec) AS lead_time_quantiles,
    sumState(weight_kg) AS total_weight_kg
FROM bench.cargo_movements
GROUP BY event_date, sc_id, zone_id, shift_id, flow_type;

CREATE TABLE bench.agg_daily_sc_zone_3b AS bench.agg_daily_sc_zone;
```

Выравнивание физической сортировки Parquet-файлов Apache Iceberg (`benchmarks/etl/spark_load.py`):

```python
df_mov.repartition("event_date").sortWithinPartitions(
    "sc_id", "zone_id", "flow_type", "event_ts"
).writeTo("iceberg.bench.cargo_movements").overwritePartitions()

df_state.coalesce(2).sortWithinPartitions(
    "sc_id", "shipment_id"
).writeTo("iceberg.bench.shipment_state").overwritePartitions()
```

### А.3. SQL-шаблоны тестовых сценариев A–D и точного подсчёта `C2_exact` (`benchmarks/queries/archetypes.py`)

Параметры `:sc` $\in \{1\dots 12\}$, `:zone` $\in \{1\dots 24\}$, `:d` $\in \{0\dots 29\}$ выбираются генератором детерминированно по `seed`:

```sql
-- Архетип A (JOIN фактов со справочником ПВЗ, Q_type = join, точный distinct)
-- L1 (Trino): COUNT(*), COUNT(DISTINCT m.shipment_id), ROUND(SUM(m.weight_kg), 2)
-- L2 (ClickHouse):
SELECT p.city_name, p.pvz_type, m.flow_type,
       count() AS scans_cnt, uniqExact(m.shipment_id) AS shipments_cnt,
       round(sum(m.weight_kg), 2) AS total_weight
FROM bench.cargo_movements m INNER JOIN bench.dim_pvz p ON m.pvz_id = p.pvz_id
WHERE m.sc_id = :sc AND m.event_date = toDate('2026-11-01') + :d AND p.is_active = 1
GROUP BY p.city_name, p.pvz_type, m.flow_type ORDER BY scans_cnt DESC LIMIT 20;

-- Архетип B (операционная витрина за 4 суток по СЦ)
SELECT zone_id, shift_id,
       countIf(flow_type = 'forward') AS forward_scans,
       countIf(flow_type = 'return') AS return_scans,
       quantile(0.95)(lead_time_sec) AS p95_lead_time
FROM bench.cargo_movements
WHERE sc_id = :sc AND event_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-04'
GROUP BY zone_id, shift_id ORDER BY zone_id, shift_id;

-- Сценарии C1 (узкий срез WHERE sc_id = :sc AND zone_id = :zone), C2 (100%, uniq/uniqMerge),
-- C2_exact (100%, точный подсчёт для W20 при eps_max = 0) и C3 (100%, COUNT + SUM):
-- C2_exact на L1 (Trino):
SELECT event_date, flow_type, COUNT(*) AS events_cnt,
       COUNT(DISTINCT shipment_id) AS unique_shipments, ROUND(SUM(weight_kg), 2) AS total_weight
FROM iceberg.bench.cargo_movements GROUP BY event_date, flow_type ORDER BY event_date, flow_type;
-- C2_exact на L2 (ClickHouse):
SELECT event_date, flow_type, count() AS events_cnt,
       uniqExact(shipment_id) AS unique_shipments, round(sum(weight_kg), 2) AS total_weight
FROM bench.cargo_movements GROUP BY event_date, flow_type ORDER BY event_date, flow_type;
-- C3 на L3 (ClickHouse AggregatingMergeTree):
SELECT event_date, flow_type,
       countMerge(events_cnt) AS events_cnt, round(sumMerge(total_weight_kg), 2) AS total_weight
FROM bench.agg_daily_sc_zone GROUP BY event_date, flow_type ORDER BY event_date, flow_type;

-- Архетип D (мутабельная витрина: 2а с FINAL и фильтром томбстоунов vs 2б без FINAL)
SELECT current_status, flow_type, count() AS shipments_cnt,
       sum(is_misrouted) AS misrouted_cnt, sum(is_lost) AS lost_cnt,
       round(sum(total_weight_kg), 2) AS total_weight
FROM bench.shipment_state_samekey FINAL
WHERE sc_id = :sc AND is_deleted = 0
GROUP BY current_status, flow_type ORDER BY shipments_cnt DESC;
```

В факторном эксперименте `7×3` запросы к `cargo_movements` (L2) и `agg_daily_sc_zone` (L3) параметризованы семью предикатами селективности (`sc_id = :sc AND zone_id = :zone` — `0,35%`; `zone_id BETWEEN 1 AND 6` — `2,08%`; `sc_id = :sc` — `8,33%`; `sc_id BETWEEN 1 AND 4` — `33,33%`; `1..6` — `50,0%`; `1..9` — `75,0%`; без `WHERE` — `100%`) и тремя проекциями (`count+sum`, `quantile(0.95)` / `quantilesMerge`, `uniq` / `uniqMerge`).

### А.4. Протокол независимой сверки и генерации нагрузки (`reconcile.py`, `in_net_worker.py`)

Эталонный обработчик `reconcile.py` читает первичные Parquet-файлы `.staging/full` и пакеты аномалий напрямую в векторы `NumPy` (битовые маски по `event_id` и `shipment_id`), выбирает для каждого ключа запись с максимальным `updated_at` и отбрасывает `is_deleted = 1`, формируя независимый вектор $\mathbf{M}_{\text{ref}}(r)$ в целом по таблице и для каждого `sc_id` $\in \{1\dots 12\}$. Рабочий модуль `in_net_worker.py` поддерживает постоянные соединения *keep-alive* на поток, выполняет прогрев пула перед окном измерения, маркирует каждый запрос уникальным тегом `run_tag` для сопоставления клиентских задержек с `system.query_log` (ClickHouse) и `system.runtime.queries` (Trino) и сохраняет массив всех времён ответа `raw_latencies_ms` и счётчик отказов `queries_err` в `benchmarks/results/*_rev2_*/all_repeats.json`.

---

## Приложение Б. Полная матрица валидации 36 контрольных профилей $\mathcal{W}_{\text{val}}$

В таблице Б.1 приведены результаты полного перебора всех пяти конфигураций (`1`, `2а`, `2б`, `3а`, `3б`) для 36 отложенных контрольных профилей (`benchmarks/results/methodology_validation_rev2.json`). Символ `×` обозначает недопустимость конфигурации по ограничениям Этапа 1 (SLA, свежесть, корректность или структура запроса); числа — эмпирические совокупные предельные затраты $C_{\text{total}}^{\text{emp}}$ ($/мес).

**Таблица Б.1. Полные результаты перебора 36 контрольных профилей витрин и сопоставление с эвристикой**

| ID | Сценарий и параметры ($N_{\text{conc}}$, $Q_{\text{total}}$, $k_{\text{part}}$, $\theta_{\text{cov}}$) | `1`, $ | `2а`, $ | `2б`, $ | `3а`, $ | `3б`, $ | Прогноз $\widehat{L}$ | Эврист. | Эмп. $L^*$ | Регрет $R$ |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **W01** | A (`JOIN`), $c=1$, 15 тыс., $k=1$, $\theta=0{,}10$ | **0,088** | 0,127 | 0,133 | × | × | **`1`** | `1` | `1` | 0,00% |
| **W02** | A (`JOIN`), $c=2$, 45 тыс., $k=1$ *(порог $\delta$)* | 0,189 | 0,187 | **0,175** | × | × | **`1`** | `1` | `1` | 7,99% |
| **W03** | A (`JOIN`), $c=2$, 200 тыс., $k=1$ | 0,455 | **0,147** | 0,153 | × | × | **`2а`** | `1` | `2а` | 0,00% |
| **W04** | A (`JOIN`), $c=8$, 2,5 млн, $k=1$ | 5,450 | **0,415** | 0,448 | × | × | **`2а`** | `2а` | `2а` | 0,00% |
| **W05** | A (`JOIN`), $c=8$, 800 тыс., $p95 \le 250$ мс | × | **0,275** | 0,343 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W06** | A (`JOIN`), $c=16$, 4 млн, $\text{fresh} \le 30$ с | × | **0,609** | 1,400 | × | × | **`2а`** | `2а` | `2а` | 0,00% |
| **W07** | B (Опер.), $c=2$, 30 тыс., $k=1$ | **0,138** | 0,185 | 0,201 | × | × | **`1`** | `1` | `1` | 0,00% |
| **W08** | B (Опер.), $c=2$, 235 тыс., $k=1$ | 0,354 | **0,152** | 0,185 | × | × | **`2а`** | `1` | `2а` | 0,00% |
| **W09** | B (Опер.), $c=8$, 3 млн, чистый поток | 3,848 | **0,476** | 1,268 | × | × | **`2а`** | `2а` | `2а` | 0,00% |
| **W10** | B (Опер.), $c=16$, 120 тыс., $p95 \le 820$ мс | 0,252 | **0,197** | 0,213 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W11** | B (Опер.), $c=32$, 6 млн, $k=2$ | 7,082 | **0,965** | 1,033 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W12** | B (Опер.), $c=48$, 10 млн, $p95 \le 1$ с | × | **1,575** | 1,618 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W13** | C3 (`add`), $c=16$, 12 млн, $p99 \le 100$ мс *(погр.)* | × | × | × | **0,878** | 4,083 | *Нет* *(ош.)* | `3а` | `3а` | — |
| **W14** | C3 (`add`), $c=16$, 12 млн, аном., $p99 \le 100$ мс *(погр.)* | × | × | × | × | **1,036** | *Нет* *(ош.)* | `3б` | `3б` | — |
| **W15** | C3 (`add`), $c=16$, 8 млн, $k=7$, $p99 \le 150$ мс | × | × | × | × | **1,493** | **`3б`** | `3б` | `3б` | 0,00% |
| **W16** | C3 (`add`), $c=16$, 10 млн, $\theta=0{,}90$ + *fallback* | × | 24,671 | 24,739 | × | **3,619** | **`3б`** | `3б` | `3б` | 0,00% |
| **W17** | C3 (`add`), $c=16$, 1,5 млн, $\theta=0{,}60$ + *fb*, $k=14$ | 5,482 | **3,856** | 4,556 | × | 5,369 | **`2а`** | `2б` | `2а` | 0,00% |
| **W18** | C3 (`add`), $c=16$, 20 тыс., $k=3$, $p95 \le 2$ с | **0,172** | 0,231 | 0,272 | × | 0,491 | **`1`** | `3б` | `1` | 0,00% |
| **W19** | C2 (`uniq`), $c=16$, 5 млн, $\varepsilon \le 2\%$, чистый | 49,134 | × | × | **22,091** | 25,297 | **`3а`** | `3а` | `3а` | 0,00% |
| **W20** | C2 (`uniq`), $c=16$, 3 млн, **точное $\varepsilon=0$** | 29,544 | **21,091** | 21,160 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W21** | C2 (`uniq`), $c=16$, 6 млн, $p99 \le 3200$ мс *(погр.)* | × | × | × | × | × | *`3а`* *(ош.)* | `3б` | *Нет* | — |
| **W22** | C1 (`quant`), $c=16$, 5 млн, $p99 \le 500$ мс *(ловушка)* | × | **2,880** | 2,948 | × | × | **`2а`** | `3б` *(ош.)* | `2а` | 0,00% |
| **W23** | C1 (`quant`), $c=16$, 8 млн, чистый *(ловушка)* | × | **4,442** | 5,234 | × | × | **`2а`** | `3а` *(ош.)* | `2а` | 0,00% |
| **W24** | C1 (`quant`), $c=16$, 25 тыс., $p95 \le 1{,}5$ с | **0,179** | 0,196 | 0,210 | × | × | **`1`** | `3б` *(ош.)* | `1` | 0,00% |
| **W25** | D (мутаб.), $c=16$, 8 млн, $k=1$, $p95 \le 250$ мс | × | × | **1,416** | × | × | **`2б`** | `2б` | `2б` | 0,00% |
| **W26** | D (мутаб.), $c=8$, 5 млн, $k=3$, $p95 \le 250$ мс | 5,778 | 2,472 | **0,940** | × | × | **`2б`** | `2б` | `2б` | 0,00% |
| **W27** | D (мутаб.), $c=8$, 600 тыс., $\text{fresh} \le 20$ с | 0,752 | **0,364** | 5,712 | × | × | **`2а`** | `2а` | `2а` | 0,00% |
| **W28** | D (мутаб.), $c=8$, 120 тыс., **$k=30$** | 0,203 | **0,134** | 2,462 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W29** | D (мутаб.), $c=8$, 150 тыс., **$\mu_{\text{cross}}=1$** | 0,237 | **0,148** | 2,466 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W30** | D (мутаб.), $c=16$, 12 млн, **$\mu_{\text{cross}}=1$** | × | × | **2,799** | × | × | **`2б`** | `2б` | `2б` | 0,00% |
| **W31** | D (мутаб.), $c=8$, 20 тыс., $k=7$ *(порог $\delta$)* | 0,089 | **0,086** | 0,259 | × | × | **`1`** | `2б` | `1` | 3,37% |
| **W32** | D (мутаб.), $c=8$, 180 тыс., $k=14$ | 0,272 | **0,163** | 0,836 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W33** | C3 (`add`), $c=16$, 6 млн, $\theta=0{,}85$, **без *fallback*** | 21,585 | **14,818** | 14,851 | × | × | **`2а`** | `3а` *(ош.)* | `2а` | 0,00% |
| **W34** | D (мутаб.), $c=16$, 90 тыс., $k=30$, $p95 \le 530$ мс | 0,156 | **0,133** | 0,877 | × | × | **`2а`** | `2б` | `2а` | 0,00% |
| **W35** | Несовместный C2 ($c=16$, $p95 \le 100$ мс) | × | × | × | × | × | **Нет** | `3а` *(ош.)* | *Нет* | — |
| **W36** | Несовместный D ($c=16$, $p95 \le 180$ мс, $\text{fresh} \le 10$ с) | × | × | × | × | × | **Нет** | `2а` *(ош.)* | *Нет* | — |
