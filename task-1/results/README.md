# Задание 1. Обоснование выбора решения для пакетной обработки данных

## Выбранное решение: Apache Airflow

Для пакетной обработки данных маркетингового отдела предлагается использовать **Apache Airflow** — open-source платформа оркестрации workflow-ов, описываемых как DAG'и (Directed Acyclic Graphs) на Python.

Объём ~1 млн записей за запуск — это нагрузка, которая комфортно ложится на Airflow в режиме оркестратора: тяжёлые трансформации делегируются Spark/BigQuery/Redshift, а Airflow управляет порядком, retry, мониторингом и уведомлениями.

## 1. Интеграции с BigQuery, Redshift, Kafka и Spark

Для всех перечисленных систем у Airflow есть готовые **provider-пакеты** (отдельные пакеты с операторами, хуками и сенсорами):

| Источник/Цель                                    | Provider-пакет                                      | Готовые операторы (примеры)                                                                            |
|--------------------------------------------------|-----------------------------------------------------|--------------------------------------------------------------------------------------------------------|
| **BigQuery**                                     | `apache-airflow-providers-google`                   | `BigQueryInsertJobOperator`, `BigQueryCheckOperator`, `BigQueryToGCSOperator`, `GCSToBigQueryOperator` |
| **Redshift**                                     | `apache-airflow-providers-amazon`                   | `RedshiftSQLOperator`, `RedshiftDataOperator`, `S3ToRedshiftOperator`, `RedshiftToS3Operator`          |
| **Kafka**                                        | `apache-airflow-providers-apache-kafka`             | `ConsumeFromTopicOperator`, `ProduceToTopicOperator`, `AwaitMessageSensor`                             |
| **Spark**                                        | `apache-airflow-providers-apache-spark`             | `SparkSubmitOperator`, `SparkSqlOperator`, `SparkJDBCOperator`                                         |
| **PostgreSQL** (источник заказов из задачи)      | `apache-airflow-providers-postgres`                 | `PostgresOperator`, `PostgresHook`                                                                     |
| **CSV/файловые хранилища** (S3/GCS/локальная ФС) | `apache-airflow-providers-amazon`, `…-google`, core | `S3KeySensor`, `FileSensor`, `LocalFilesystemToS3Operator`                                             |

То есть **разработка ускоряется**: вместо написания собственных коннекторов команда использует готовые операторы и хуки, настраивая только Connections в UI.

## 2. Ветвления, условные операторы и event-triggers

- **Ветвления**: `BranchPythonOperator` / `@task.branch` — выбирает следующую ветку по условию (например, идти ли в путь «success» или «alert»). Также есть `ShortCircuitOperator` для отсечения веток.
- **Условные операторы**: правила `trigger_rule` (`all_success`, `one_failed`, `none_failed_or_skipped`, `all_done` и др.) позволяют управлять запуском задач при разных исходах upstream-задач.
- **Event-triggers**:
  - **Datasets / Asset-based scheduling** — DAG запускается, когда другой DAG обновил «данные» (Dataset).
  - **Sensors** (`FileSensor`, `S3KeySensor`, `ExternalTaskSensor`, `AwaitMessageSensor` для Kafka) — ждут наступления события.
  - **Deferrable triggers** — асинхронное ожидание без занятия слота воркера.
  - **REST API / TriggerDagRunOperator** — запуск из внешних систем по событию.

## 3. Fallback-logic, retry и email-уведомления из коробки

Всё это поддерживается на уровне настроек задачи, без дополнительного кода:

- **Retry**: параметры `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay` задаются прямо в `default_args` или на уровне отдельной задачи.
- **Fallback-logic**: callback'и `on_failure_callback`, `on_retry_callback`, `on_success_callback`, плюс `trigger_rule='one_failed'` для веток-восстановления. Также есть SLA-механизм и `sla_miss_callback`.
- **Email-уведомления**: параметры `email`, `email_on_failure`, `email_on_retry` + настройка SMTP в `airflow.cfg`. Помимо email, готовые провайдеры дают Slack/Telegram/PagerDuty/MS Teams нотификации.
- **Мониторинг**: встроенный Web UI с историей запусков, Gantt-диаграммой, графом задач, логами по каждой попытке; экспорт метрик в StatsD/Prometheus/OpenTelemetry.

## 4. Развёртывание в облаке

Airflow портируем и есть три практичных варианта для облака:

1. **Managed-сервисы** — наименьшая операционная нагрузка:
   - **Google Cloud Composer** (Airflow поверх GKE),
   - **AWS Managed Workflows for Apache Airflow (MWAA)**,
   - **Astronomer** (мультиоблако).

   Команда занимается DAG'ами, а инфраструктуру (БД метаданных, scheduler, воркеры, обновления) обслуживает провайдер.

2. **Self-hosted в Kubernetes** через официальный Helm-chart с `KubernetesExecutor` или `CeleryKubernetesExecutor` — каждая задача запускается в отдельном pod'е, автоскейлинг по нагрузке. Подходит, когда есть свой K8s-кластер и нужны строгие политики безопасности.

3. **Self-hosted на VM** через `docker-compose` или `systemd` — для небольших инсталляций и dev/stage.

Поскольку POC ниже использует именно `docker-compose`, миграция на managed-сервис или Helm-chart в облаке сводится к переносу папки `dags/` и настройке Connections — код DAG не меняется.

## 5. POC

В этой же папке `task-1/` подготовлен POC:

- `docker-compose.yml` — один контейнер Airflow в режиме `standalone` (SQLite + `SequentialExecutor`). Отдельный Postgres и SMTP-сервер для POC не нужны.
- `dags/marketing_pipeline.py` — DAG, который демонстрирует:
  - чтение из источника (моки CSV-файла со статусами доставок и таблицы заказов в PostgreSQL — реализованы как Python-таски с генерацией данных через `random`);
  - анализ данных и **ветвление** (`BranchPythonOperator`) — по доле успешных доставок идём либо в ветку «всё хорошо», либо в ветку «алерт»;
  - **retry-политику** (3 попытки с экспоненциальным backoff) на «нестабильной» задаче, которая случайно падает;
  - **email-уведомления** при успешном (`on_success_callback`) и неуспешном (`on_failure_callback`) завершении пайплайна. Чтобы не поднимать SMTP, в POC «отправка письма» реализована Python-таском, который пишет в лог префикс `[EMAIL MOCK] ...`. В реальной системе мок заменяется на `EmailOperator` + настройку SMTP / Slack-оператор из провайдера — структура DAG не меняется.

