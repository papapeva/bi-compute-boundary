# Бенчмарки экспериментального стенда

Набор скриптов для воспроизведения экспериментов по трём уровням размещения BI-витрин:
- **Уровень 1 (`level1_trino`)**: Trino поверх Apache Iceberg (MinIO S3 + Iceberg REST Catalog).
- **Уровень 2 (`level2_ch`)**: ClickHouse `MergeTree` / `ReplacingMergeTree(updated_at)` (расчёт на лету).
- **Уровень 3 (`level3_ch_agg`)**: ClickHouse `MaterializedView` + `AggregatingMergeTree` (предрасчёт для Архетипа C).

## Порядок запуска (из корня репозитория)

1. Инициализация схем и таблиц:
```powershell
.\.venv\Scripts\python.exe -m benchmarks.etl.init_schema --reset
```

2. Генерация данных и загрузка в ClickHouse + Iceberg (профиль `spark` поднимается и останавливается автоматически):
   - Для быстрой проверки (`smoke`, 100 тыс. движений):
     ```powershell
     .\.venv\Scripts\python.exe -m benchmarks.etl.generate_and_load --scale smoke
     ```
   - Для среднего (`medium`, 2.5 млн) или полного (`full`, 15 млн) прогона:
     ```powershell
     .\.venv\Scripts\python.exe -m benchmarks.etl.generate_and_load --scale full
     ```

3. Сверка корректности (reconciliation):
```powershell
.\.venv\Scripts\python.exe -m benchmarks.runner.reconcile --scale smoke
```

4. Запуск нагрузочного прогона (архетипы A–D):
```powershell
.\.venv\Scripts\python.exe -m benchmarks.runner.run_benchmark --scale smoke --concurrency 4 --duration 15
```

5. Эмуляция аномалий потока и обслуживание Iceberg:
```powershell
.\.venv\Scripts\python.exe -m benchmarks.etl.anomalies --action late_data --scale smoke --rows 2000
.\.venv\Scripts\python.exe -m benchmarks.etl.anomalies --action duplicate_batch --scale smoke --rows 1000
.\.venv\Scripts\python.exe -m benchmarks.etl.anomalies --action mutations --max-shipment-id 500
.\.venv\Scripts\python.exe -m benchmarks.etl.anomalies --action compact
```
