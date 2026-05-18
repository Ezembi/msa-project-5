"""
POC-пайплайн для маркетингового отдела.

Демонстрирует на моках/random:
  1. Чтение из источников (CSV-файл со статусами доставок и таблица заказов в БД).
  2. Анализ данных и ветвление пайплайна по условию (доле успешных доставок).
  3. Email-уведомления при успешном и неуспешном завершении пайплайна
     (в POC реальный SMTP не используется — отправка письма мокается логированием).
  4. Retry-политика для шагов пайплайна (включая нестабильную задачу).
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule


# ---------- callbacks (вместо реального SMTP — логируем) ----------

def _notify_success(context):
    """Срабатывает при успешном завершении финальной задачи."""
    print(
        f"[EMAIL MOCK] to=marketing-alerts@example.com "
        f"subject='[OK] DAG {context['dag'].dag_id} завершён успешно' "
        f"run_id={context['run_id']}"
    )


def _notify_failure(context):
    """Срабатывает при падении любой задачи (через on_failure_callback в default_args)."""
    ti = context.get("task_instance")
    print(
        f"[EMAIL MOCK] to=marketing-alerts@example.com "
        f"subject='[FAIL] Task {ti.task_id} упала' "
        f"try_number={ti.try_number} run_id={context['run_id']}"
    )


# ---------- default_args с retry ----------
# email_on_failure намеренно False: SMTP в POC не настроен,
# уведомления реализованы через on_failure_callback (см. выше) и отдельные таски-моки.

default_args = {
    "owner": "marketing",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(seconds=15),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=2),
    "on_failure_callback": _notify_failure,
}


# ---------- task-функции ----------

def read_deliveries_csv(**_):
    """Мок чтения CSV со статусами доставок."""
    n = 1000
    statuses = ["DELIVERED", "IN_TRANSIT", "FAILED", "RETURNED"]
    rows = [
        {"user_id": i, "status": random.choices(statuses, weights=[70, 15, 10, 5])[0]}
        for i in range(n)
    ]
    print(f"Прочитано {n} строк из CSV (мок).")
    return rows


def read_orders_db(**_):
    """Мок чтения таблицы заказов из PostgreSQL."""
    n = 1000
    rows = [
        {"order_id": i, "user_id": i, "amount": round(random.uniform(100, 10_000), 2)}
        for i in range(n)
    ]
    print(f"Прочитано {n} заказов из PostgreSQL (мок).")
    return rows


def unstable_enrichment(**_):
    """
    Шаг обогащения, который случайно падает.
    Демонстрирует работу retry-политики из default_args.
    """
    if random.random() < 0.6:
        raise RuntimeError("Внешний API недоступен (моковая ошибка для демонстрации retry)")
    print("Обогащение прошло успешно.")
    return "enriched"


def analyze_and_branch(**context):
    """
    Анализирует доставки и решает, в какую ветку идти.
    Возвращает task_id ветки — это и есть условный оператор для пайплайна.
    """
    ti = context["task_instance"]
    deliveries = ti.xcom_pull(task_ids="read_deliveries_csv")
    delivered = sum(1 for d in deliveries if d["status"] == "DELIVERED")
    ratio = delivered / len(deliveries)
    print(f"Доля доставленных: {ratio:.2%}")

    threshold = 0.75
    if ratio >= threshold:
        return "branch_ok"
    return "branch_alert"


def send_alert_email_mock(**_):
    """Мок отправки письма-алерта: вместо SMTP пишем в лог."""
    print(
        "[EMAIL MOCK] to=marketing-alerts@example.com "
        "subject='[ALERT] Низкая доля доставленных заказов' "
        "body='Доля доставленных в последнем запуске ниже порога 75%.'"
    )


def send_success_email_mock(**_):
    """Мок отправки письма об успехе."""
    print(
        "[EMAIL MOCK] to=marketing-alerts@example.com "
        "subject='[OK] Пайплайн маркетинга завершён успешно' "
        "body='Отчёт доступен в BI.'"
    )


def build_report(**_):
    """Финальная сборка отчёта — заглушка."""
    print("Отчёт собран и отправлен в BI (мок).")


# ---------- DAG ----------

with DAG(
    dag_id="marketing_pipeline",
    description="POC пайплайна пакетной обработки данных для маркетинга",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["poc", "marketing", "task-1"],
) as dag:

    read_csv = PythonOperator(
        task_id="read_deliveries_csv",
        python_callable=read_deliveries_csv,
    )

    read_orders = PythonOperator(
        task_id="read_orders_db",
        python_callable=read_orders_db,
    )

    enrich = PythonOperator(
        task_id="unstable_enrichment",
        python_callable=unstable_enrichment,
    )

    branch = BranchPythonOperator(
        task_id="analyze_and_branch",
        python_callable=analyze_and_branch,
    )

    branch_ok = EmptyOperator(task_id="branch_ok")
    branch_alert = EmptyOperator(task_id="branch_alert")

    alert_email = PythonOperator(
        task_id="send_alert_email",
        python_callable=send_alert_email_mock,
    )

    report = PythonOperator(
        task_id="build_report",
        python_callable=build_report,
        # обе ветки могут схлопнуться в финальный отчёт
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        on_success_callback=_notify_success,
    )

    success_email = PythonOperator(
        task_id="send_success_email",
        python_callable=send_success_email_mock,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    [read_csv, read_orders] >> enrich >> branch
    branch >> branch_ok >> report
    branch >> branch_alert >> alert_email >> report
    report >> success_email
