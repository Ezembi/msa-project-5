# Задание 4. Реализация ETL с использованием Spring Batch - результаты

## Краткое резюме

Для ETL-обработки отчётов по остаткам TradeWare предложено использовать **Spring Batch 5** (поверх Spring Boot 3.5), развёрнутый в Kubernetes (GKE) и читающий входные CSV-файлы из Google Cloud Storage. JobRepository и доменные таблицы живут в существующем PostgreSQL (Cloud SQL). Запуск - K8s CronJob по расписанию + on-demand-триггер из монолита по факту загрузки нового файла.

Решение опирается на:
- chunk-обработку Spring Batch (`FlatFileItemReader` -> `ItemProcessor` -> `JdbcBatchItemWriter`) - снимает построчную нагрузку на онлайн-БД монолита,
- автоматическую restart-семантику через JobRepository (`BATCH_*`) - джоб можно перезапустить с точки сбоя,
- Java/Spring-стек, которым уже владеет команда - быстрый ROI на внедрение,
- Kubernetes как раннер - расписание, ресурсы и масштабирование без отдельной платформы оркестрации.

## Состав результатов

- [ADR.md](ADR.md) - архитектурное решение: функциональные и нефункциональные требования, обоснование выбора Spring Batch, рассмотренные альтернативы (Airflow, Spark, K8s Job, Spring Cloud Data Flow), недостатки и риски.
- [C4.puml](C4.puml) - C4-диаграмма контейнеров целевой архитектуры со Spring Batch-компонентом, монолитом, GCS, PostgreSQL, мониторингом и нотификациями.
- POC-приложение в каталоге [../complete](../complete) - готовый Spring Batch-проект с docker-compose для PostgreSQL и Java-приложения. Содержит:
  - `BatchConfiguration.java` - конфигурация Job/Step/Reader/Writer,
  - `ProductItemProcessor.java` - обогащение товаров данными из таблицы `loyality_data`,
  - `JobCompletionNotificationListener.java` - вывод итогового состояния таблицы `products` после Job'а,
  - `product-data.csv` + `loyality_data.csv` - входные данные,
  - `schema-all.sql` - DDL доменных таблиц.

## POC - демонстрация работы

POC реализует сценарий из задания:

1. **Extract** - `FlatFileItemReader` читает `product-data.csv` (5 строк - hammer, sink, roof_shell, priming, clapboard).
2. **Transform** - `ProductItemProcessor` для каждой строки выполняет `SELECT * FROM loyality_data WHERE productSku=?` и, если запись найдена, подменяет поле `productData` (программа лояльности) на значение из справочника.
3. **Load** - `JdbcBatchItemWriter` пишет обработанные строки чанками по 3 в таблицу `products` через `INSERT`.
4. **Post-Job** - `JobCompletionNotificationListener` после успешного завершения выводит итоговое содержимое таблицы `products` в лог.

### Ожидаемый итог в таблице products

| productid | productsku | productname | productamount | productdata  |
|----------:|-----------:|:------------|--------------:|:-------------|
|         1 |      20001 | hammer      |            45 | Loyality_on  |
|         2 |      30001 | sink        |            20 | Loyality_on  |
|         3 |      40001 | roof_shell  |           256 | Loyality_on  |
|         4 |      50001 | priming     |            67 | Loyality_on  |
|         5 |      60001 | clapboard   |           120 | Loyality_on  |

У первых четырёх строк `productData` изменился с `Loyality_off` (из CSV) на `Loyality_on` (после обогащения из `loyality_data`); пятая строка уже была `Loyality_on` в CSV.

## Оценки рассмотренных альтернатив

| Решение                    | Подходит для кейса TradeWare |
|:---------------------------|:-----------------------------|
| Spring Batch (выбрано)     | хорошо                       |
| Apache Airflow             | хорошо (как оркестратор над несколькими Spring Batch-ами в будущем) |
| Apache Spark               | средне (избыточен под ~400k-1.2M строк) |
| K8s Job без фреймворка     | средне (придётся самим писать restart/retry/skip) |
| Spring Cloud Data Flow     | средне (полезен, когда джоб станет >1) |
| Самописный ETL в монолите  | плохо (текущее состояние, не масштабируется) |
