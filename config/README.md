# Конфигурация экспериментального стенда

## Аппаратный контекст
- CPU: AMD Ryzen 7 9700X (8 ядер / 16 потоков)
- RAM: 32 ГБ DDR5
- Диск: 400 ГБ NVMe
- ОС: Windows + Docker Desktop (WSL 2)

## Распределение ресурсов контейнеров
- `trino`: `4.0 CPU`, `4 GB RAM` (`-Xmx3G` в `trino/jvm.config`)
- `clickhouse`: `4.0 CPU`, `4 GB RAM`
- `minio`: `1.0 CPU`, `1 GB RAM`
- `iceberg-rest`: `0.5 CPU`, `512 MB RAM`
- `spark` (профиль `etl`): `4.0 CPU`, `6 GB RAM` — запускается только на этапах генерации данных, мутаций и компакции, чтобы не конкурировать с Trino и ClickHouse во время BI-замеров.

## Основные команды
Запуск базового стенда (без Spark):
```powershell
docker compose -f config/docker-compose.yml up -d
```

Запуск ETL-контейнера Spark (по необходимости):
```powershell
docker compose -f config/docker-compose.yml --profile etl up -d spark
```

Остановка Spark после заливки/компакции перед замерами BI:
```powershell
docker compose -f config/docker-compose.yml --profile etl stop spark
```

Порты сервисов:
- MinIO S3 API: `http://localhost:9000` (консоль: `http://localhost:9001`, логин/пароль: `admin` / `password123`)
- Iceberg REST Catalog: `http://localhost:8181`
- Trino UI / JDBC / HTTP: `http://localhost:8080`
- ClickHouse HTTP: `http://localhost:8123`, Native: `localhost:9002` (БД `bench`, логин/пароль: `bench` / `bench_password`)
