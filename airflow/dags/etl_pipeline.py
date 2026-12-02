from __future__ import annotations

from datetime import datetime, timedelta
import os
from pathlib import Path
import subprocess
from typing import Any

from airflow.decorators import dag, task


SQL_DIR = Path(os.environ.get("SQL_SCRIPTS_DIR", "/opt/airflow/sql"))

PG_ENV = {
    "PGHOST": os.environ.get("ETL_POSTGRES_HOST", "postgres"),
    "PGPORT": os.environ.get("ETL_POSTGRES_PORT", "5432"),
    "PGDATABASE": os.environ.get("ETL_POSTGRES_DB", "etl_warehouse"),
    "PGUSER": os.environ.get("ETL_POSTGRES_USER", "etl_user"),
    "PGPASSWORD": os.environ.get("ETL_POSTGRES_PASSWORD", "etl_password"),
    "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
}


def _run_psql(sql: str | None = None, sql_file: Path | None = None) -> str:
    """Ejecuta una consulta SQL o un archivo .sql usando psql con ON_ERROR_STOP=1."""
    cmd = [
        "psql",
        "-v",
        "ON_ERROR_STOP=1",
        "-t",
        "-A",
        "-h",
        PG_ENV["PGHOST"],
        "-p",
        PG_ENV["PGPORT"],
        "-U",
        PG_ENV["PGUSER"],
        "-d",
        PG_ENV["PGDATABASE"],
    ]

    if sql_file is not None:
        cmd.extend(["-f", str(sql_file)])
    elif sql is not None:
        cmd.extend(["-c", sql])
    else:
        raise ValueError("Debes indicar 'sql' o 'sql_file'.")

    result = subprocess.run(
        cmd,
        env=PG_ENV,
        text=True,
        capture_output=True,
        check=False,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Error ejecutando psql (código {result.returncode}):\n"
            f"STDOUT: {result.stdout.strip()}\n"
            f"STDERR: {result.stderr.strip()}"
        )

    return result.stdout.strip()


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}


@dag(
    dag_id="etl_tag_events_pipeline",
    default_args=default_args,
    description="ETL batch desde raw hacia clean y analytics con bifurcación tras limpieza en paralelo y quality checks",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "postgres", "kafka-stream", "analytics"],
)
def etl_tag_events_pipeline():

    @task
    def check_raw_data() -> int:
        raw_count_str = _run_psql(sql="SELECT COUNT(*) FROM raw.tag_events;")
        raw_errors_str = _run_psql(sql="SELECT COUNT(*) FROM raw.tag_errors;")

        raw_count = int(raw_count_str or "0")
        raw_errors = int(raw_errors_str or "0")

        print(
            f"Registros en raw.tag_events: {raw_count} | "
            f"Registros en raw.tag_errors: {raw_errors}"
        )

        if raw_count <= 0:
            raise ValueError("No hay registros en raw.tag_events para procesar.")

        return raw_count

    @task
    def transform_clean_events(raw_count: int) -> dict[str, Any]:
        print(f"Limpiando eventos (raw_count={raw_count}) con 02_transform_clean.sql...")
        try:
            output = _run_psql(sql_file=SQL_DIR / "02_transform_clean.sql")
            return {"task": "transform_clean_events", "ok": True, "output": output}
        except Exception as exc:
            return {"task": "transform_clean_events", "ok": False, "error": str(exc)}

    @task
    def transform_clean_errors(raw_count: int) -> dict[str, Any]:
        print(f"Limpiando errores (raw_count={raw_count}) con 03_transform_errors.sql...")
        try:
            output = _run_psql(sql_file=SQL_DIR / "03_transform_errors.sql")
            return {"task": "transform_clean_errors", "ok": True, "output": output}
        except Exception as exc:
            return {"task": "transform_clean_errors", "ok": False, "error": str(exc)}

    @task.branch
    def evaluate_clean_results(events_result: dict[str, Any], errors_result: dict[str, Any]) -> str:
        events_ok = bool(events_result.get("ok"))
        errors_ok = bool(errors_result.get("ok"))

        print(f"Resultado limpieza eventos: {events_result}")
        print(f"Resultado limpieza errores: {errors_result}")

        if events_ok and errors_ok:
            print("Ambas limpiezas OK -> continuando hacia build_analytics_marts.")
            return "build_analytics_marts"

        print("Se detectó un problema en la limpieza -> derivando a alert_clean_failure.")
        return "alert_clean_failure"

    @task
    def alert_clean_failure(events_result: dict[str, Any], errors_result: dict[str, Any]) -> None:
        mensajes = []
        if not events_result.get("ok"):
            mensajes.append(f"[Eventos] {events_result.get('error')}")
        if not errors_result.get("ok"):
            mensajes.append(f"[Errores] {errors_result.get('error')}")

        detalle = " | ".join(mensajes) if mensajes else "Fallo no especificado en limpieza."
        print(f"ALERTA ETL: Problema durante la transformación a clean -> {detalle}")

        # Si quieres que además marque la tarea como fallida tras avisar, descomenta la siguiente línea:
        # raise RuntimeError(f"Fallo en limpieza a clean: {detalle}")

    @task
    def build_analytics_marts() -> str:
        print("Construyendo marts analíticos con 04_build_marts.sql...")
        _run_psql(sql_file=SQL_DIR / "04_build_marts.sql")
        return "analytics_ok"

    @task
    def run_quality_checks(analytics_status: str) -> str:
        print(f"Estado de analytics: {analytics_status}. Ejecutando quality checks...")
        output = _run_psql(sql_file=SQL_DIR / "05_quality_checks.sql")
        if output:
            print(output)
        return "quality_ok"

    # Flujo del DAG:
    # 1. Comprobar raw
    raw_rows = check_raw_data()

    # 2. Dos tareas de limpieza en paralelo
    events_res = transform_clean_events(raw_rows)
    errors_res = transform_clean_errors(raw_rows)

    # 3. Unión en tarea "if" (@task.branch)
    branch_decision = evaluate_clean_results(events_res, errors_res)

    # 4. Rama de aviso o rama normal (marts -> quality checks)
    alert_task = alert_clean_failure(events_res, errors_res)
    marts_done = build_analytics_marts()
    quality_done = run_quality_checks(marts_done)

    branch_decision >> [alert_task, marts_done]


dag_instance = etl_tag_events_pipeline()