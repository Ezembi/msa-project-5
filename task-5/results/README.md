# Задание 5. Мониторинг, оповещение и логирование Spring Batch-приложения - результаты

## Краткое резюме

Для Spring Batch ETL-приложения из task-4 добавлены три блока observability:

| Блок         | Стек                                                              | Что делает                                                                                  |
|:-------------|:------------------------------------------------------------------|:--------------------------------------------------------------------------------------------|
| **Метрики**  | Spring Boot Actuator + Micrometer Prometheus + Prometheus         | Собирает JVM + Spring Batch + HikariCP метрики каждые 5 c                                   |
| **Дашборды** | Grafana 12                                                        | 8 панелей: CPU, Heap, статус Job, длительность, throughput read/process/write, шаги, пул БД |
| **Алертинг** | Grafana Unified Alerting (правила в провижининге)                 | 2 алерта: упавший Job и Heap > 80%                                                          |
| **Логи**     | Logback (JSON) -> Filebeat -> Logstash -> Elasticsearch -> Kibana | Только логи контейнера `batch-processing` уходят в индекс `batch-processing-*`              |

Архитектура - в [C4.puml](C4.puml). Запуск и проверка - в `task-5/STEP_BY_STEP.md`.

## 1. Обоснование выбора метрик

Метрики выбраны под три класса вопросов, которые задают эксплуатация и бизнес: «работает ли вообще», «работает ли быстро», «не на пределе ли ресурсов». Все они уже экспортируются Spring Boot Actuator + Micrometer Prometheus, дополнительной инструментации не требуется.

| №   | Метрика                                                              | Зачем                                                                                                                                   |
|:----|:---------------------------------------------------------------------|:----------------------------------------------------------------------------------------------------------------------------------------|
| 1   | `spring_batch_job_seconds_count{status="COMPLETED"\|"FAILED"}`       | Главный индикатор корректности: сколько джобов отработало успешно, сколько упало. Основа алерта о падении.                              |
| 2   | `spring_batch_job_seconds_max` / `_sum` / `_count`                   | Длительность последнего/среднего Job - проверка SLA «до 30 c на 2000 строк».                                                            |
| 3   | `spring_batch_step_seconds_*` (с тегом `name`, `status`)             | Где «висит» пайплайн - чтение, обработка или запись. По тегу `status` видно skip/fail на уровне шага.                                   |
| 4   | `spring_batch_item_read_seconds_count`                               | Throughput чтения CSV. Резкое падение - проблема с GCS / файлом.                                                                        |
| 5   | `spring_batch_item_process_seconds_count`                            | Throughput трансформации (обогащение из loyality_data).                                                                                 |
| 6   | `spring_batch_chunk_write_seconds_count`                             | Throughput записи в Postgres. Падение - индикатор проблем с БД (locks, медленные индексы).                                              |
| 7   | `process_cpu_usage`                                                  | Нагрузка на CPU процесса. Высокая - подозрение на узкое место в ItemProcessor.                                                          |
| 8   | `jvm_memory_used_bytes` / `jvm_memory_max_bytes` (area=heap/nonheap) | Использование heap - источник OOM при больших чанках; основа алерта о heap > 80%.                                                       |
| 9   | `hikaricp_connections_active` / `_idle` / `_pending`                 | Пул соединений к БД. `pending > 0` стабильно - воркеры ждут коннект и теряют throughput.                                                |

**Что НЕ берём в дашборд осознанно:** низкоуровневые метрики типа `jvm_gc_*` детально по типам сборщиков, `tomcat_*` (Job не обслуживает HTTP-нагрузку), бизнес-метрики на этапе POC. Их добавлять имеет смысл при появлении конкретных инцидентов.

## 2. Обоснование выбора способа отправки метрик: Prometheus Agent vs JMX Exporter

| Критерий                                  | Prometheus Agent (Micrometer + Actuator) - **выбрано**                                              | JMX Exporter                                                                              |
|:------------------------------------------|:----------------------------------------------------------------------------------------------------|:------------------------------------------------------------------------------------------|
| Поддержка Spring Batch out-of-the-box     | Хорошо - есть `BatchMetrics` Micrometer, экспортируются автоматически при наличии стартера          | Средне - часть метрик доступна через JMX MBeans Spring Batch, но названия неудобные       |
| Объём конфигурации                        | Хорошо - 1 зависимость + 3 строки в `application.properties`                                        | Плохо - нужен java-agent jar, YAML-config с правилами трансляции `MBean -> Prometheus`    |
| Семантика метрик (units, tags)            | Хорошо - метрики уже в формате Prometheus с правильными labels                                      | Средне - метки извлекаются регулярками, легко ошибиться                                   |
| Перформанс                                | Хорошо - registry в процессе, scrape pull-моделью                                                   | Средне - JMX-вызовы на каждый scrape                                                      |
| Гибкость в добавлении кастомных метрик    | Хорошо - `MeterRegistry.counter(...)` / `@Timed` / `Observation` API                                | Плохо - нужно сначала экспонировать MBean, потом маппить                                  |

**Вывод**: для Spring Boot-приложения Micrometer + `/actuator/prometheus` - стандарт де-факто. JMX Exporter оставляем для legacy-JVM-приложений, к которым нет доступа к коду.

В проекте: добавлены `spring-boot-starter-actuator` и `micrometer-registry-prometheus`, открыт endpoint `/actuator/prometheus`, Prometheus в `prometheus.yml` скрейпит `app:8080` каждые 5 секунд. Тег `application=batch-processing` навешивается через `management.metrics.tags.application`.

## 3. Обоснование выбора способа отправки логов: Filebeat -> Logstash -> Elasticsearch

Рассмотрены три способа.

| Способ                                                    | Плюсы                                                                                                                                                                                      | Минусы                                                                                            | Оценка |
|:----------------------------------------------------------|:-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:--------------------------------------------------------------------------------------------------|:-------|
| **Filebeat от docker stdout -> Logstash -> ES** (выбрано) | Прозрачно: приложение пишет в stdout (12-factor), filebeat собирает с docker.sock. Logstash даёт парсинг JSON и обогащение. Один и тот же конвейер работает в K8s через Filebeat DaemonSet | Дополнительный hop (Logstash); чуть дороже по ресурсам, чем direct-ship                           | хорошо |
| **Filebeat напрямую в Elasticsearch (без Logstash)**      | Меньше компонентов, меньше задержка                                                                                                                                                        | Парсинг JSON и преобразования полей придётся делать через ingest pipeline в ES - менее гибко      | средне |
| **Logback Logstash TCP appender напрямую в Logstash**     | Минимальный overhead, нет посредника                                                                                                                                                       | Хрупко: при падении Logstash приложение блокируется на отправке или теряет логи; нет буферизации. | плохо  |

**Почему Filebeat + Logstash, а не direct-ship**: при росте числа приложений и форматов логов (Spring Batch, монолит, фронтенд) удобнее иметь один Logstash pipeline для парсинга/обогащения, чем разлапистый ingest pipeline в ES. К тому же Filebeat сам буферизует и переотправляет события при потере связи с Logstash - приложение этого не делает.

**Формат логов**: `logstash-logback-encoder` пишет JSON со структурой `{ts, level, logger, msg, thread, trace, span, app, ...}`. Logstash парсит этот JSON во вложенный документ `app.*` и оставляет читабельное поле `message`. В Kibana ищется и по тексту, и по полям (`app.level: ERROR`).

**Изоляция от шума**: Filebeat включает `drop_event` по `container.name != "batch-processing"`, чтобы в ES не текли логи postgres/prometheus/grafana - это уменьшает объём индекса и проще ставить алерты по ошибкам приложения.

## 4. Обоснование конфигурации алертов

Выбрано **Grafana Unified Alerting** вместо Prometheus Alertmanager:
- проще управлять (правила и contact points - в одном UI вместе с дашбордами),
- не нужно держать отдельный Alertmanager-контейнер,
- для POC достаточно provisioning через YAML (`grafana/provisioning/alerting/*.yml`).

Заведены 2 правила:

| Правило                   | Условие                                                                                       | Severity | Окно   | Why                                                                                   |
|:--------------------------|:----------------------------------------------------------------------------------------------|:---------|:-------|:--------------------------------------------------------------------------------------|
| `Spring Batch Job FAILED` | `sum(spring_batch_job_seconds_count{status="FAILED"}) > 0` за 10 минут, удержание 1 минута    | critical | 10 мин | Реакция на отказ обработки данных - бизнес-критичный сигнал                           |
| `JVM Heap > 80%`          | `100 * sum(jvm_memory_used_bytes{area="heap"}) / sum(jvm_memory_max_bytes{area="heap"}) > 80` | warning  | 2 мин  | Предупреждение об угрозе OOM, чтобы было время подкрутить chunk size / увеличить heap |

Contact point в POC - webhook на `localhost:3000/api/health` (просто чтобы алерт «сработал и пошёл»). В проде заменяется на Slack/Telegram/Email-канал через тот же YAML.

## 5. Оценки решения

| Компонент                                | Готовность к продакшну                                                                     |
|:-----------------------------------------|:-------------------------------------------------------------------------------------------|
| Метрики (Actuator + Prometheus)          | хорошо                                                                                     |
| Дашборды Grafana                         | хорошо                                                                                     |
| Алертинг (Grafana Unified)               | средне (нужен реальный contact point: Slack/Email)                                         |
| Логирование (Filebeat -> Logstash -> ES) | хорошо                                                                                     |
| Kibana Discover                          | средне (в POC index pattern создаётся вручную, в проде - через provisioning Saved Objects) |
