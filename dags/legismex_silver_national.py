"""
DAG Silver — Fuentes Nacionales (Diputados, Senado, DOF).

Lee los archivos NDJSON del Bronze (raw/legismex/...) y produce Parquet
limpios en Silver (silver/legismex/nacional/...).

Corre 2 horas después de los DAGs Bronze nacionales:
  - legismex_gaceta_diputados → 8 AM  ─┐
  - legismex_senado           → 9 AM  ─┤→ Silver a las 12 PM
  - legismex_dof              → 10 AM ─┘

Transformaciones por entidad:
  - periodos:    dedup por url_base
  - votaciones:  parseo de fecha, fill votos nulos → 0, dedup por (fecha, asunto)
  - iniciativas: parseo de fecha_presentacion, dedup por (titulo, fecha_presentacion)
  - dictamenes:  parseo de fecha, dedup por (titulo, fecha)
  - senado docs: dedup por url
  - dof docs:    parseo de fecha_edicion, dedup por url
"""

from __future__ import annotations

import sys
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable

# Permite importar desde dags/utils/
sys.path.insert(0, os.path.dirname(__file__))

from utils.silver import (
    common_transform,
    read_bronze,
    silver_key_nacional,
    write_silver,
)

S3_BUCKET = Variable.get("LEGISMEX_S3_BUCKET", default_var="my-legismex-bucket")
S3_PREFIX = Variable.get("LEGISMEX_S3_PREFIX", default_var="legismex")

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="legismex_silver_national",
    description="Silver — limpieza y normalización de fuentes legislativas nacionales",
    schedule="0 12 * * *",  # Noon diario, 2h después del último Bronze nacional
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "silver", "nacional"],
)
def silver_national_dag():

    # -----------------------------------------------------------------------
    # Gaceta Parlamentaria — Periodos
    # -----------------------------------------------------------------------
    @task()
    def silver_periodos(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/gaceta/periodos/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="gaceta_diputados",
            ds=ds,
            date_cols=[],
            dedup_cols=["url_base"],
        )
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "gaceta", "periodos", ds))

    # -----------------------------------------------------------------------
    # Gaceta Parlamentaria — Votaciones
    # -----------------------------------------------------------------------
    @task()
    def silver_votaciones(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/gaceta/votaciones/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="gaceta_diputados",
            ds=ds,
            date_cols=["fecha"],
            dedup_cols=["fecha", "asunto"],
            fill_nulls={"votos_favor": 0, "votos_contra": 0, "abstenciones": 0},
        )
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "gaceta", "votaciones", ds))

    # -----------------------------------------------------------------------
    # Gaceta Parlamentaria — Iniciativas
    # -----------------------------------------------------------------------
    @task()
    def silver_iniciativas(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/gaceta/iniciativas/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="gaceta_diputados",
            ds=ds,
            date_cols=["fecha_presentacion"],
            dedup_cols=["titulo", "fecha_presentacion"],
        )
        # Normalizar booleano dictaminada
        if "dictaminada" in df.columns:
            df["dictaminada"] = df["dictaminada"].fillna(False).astype(bool)
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "gaceta", "iniciativas", ds))

    # -----------------------------------------------------------------------
    # Gaceta Parlamentaria — Dictámenes
    # -----------------------------------------------------------------------
    @task()
    def silver_dictamenes(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/gaceta/dictamenes/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="gaceta_diputados",
            ds=ds,
            date_cols=["fecha"],
            dedup_cols=["titulo", "fecha"],
        )
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "gaceta", "dictamenes", ds))

    # -----------------------------------------------------------------------
    # Senado — Gaceta del día
    # -----------------------------------------------------------------------
    @task()
    def silver_senado(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/senado/gaceta_del_dia/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="senado",
            ds=ds,
            date_cols=[],
            dedup_cols=["url"],
        )
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "senado", "gaceta_del_dia", ds))

    # -----------------------------------------------------------------------
    # DOF — Edición del día
    # -----------------------------------------------------------------------
    @task()
    def silver_dof(ds: str = None) -> str:
        bronze_key = f"raw/{S3_PREFIX}/dof/edicion_del_dia/{ds}.ndjson"
        df = read_bronze(S3_BUCKET, bronze_key)
        df = common_transform(
            df,
            estado="federal",
            fuente="dof",
            ds=ds,
            date_cols=["fecha_edicion"],
            dedup_cols=["url"],
        )
        return write_silver(df, S3_BUCKET, silver_key_nacional(S3_PREFIX, "dof", "edicion_del_dia", ds))

    # Todas las tareas son independientes entre sí — corren en paralelo
    silver_periodos()
    silver_votaciones()
    silver_iniciativas()
    silver_dictamenes()
    silver_senado()
    silver_dof()


silver_national_dag()
