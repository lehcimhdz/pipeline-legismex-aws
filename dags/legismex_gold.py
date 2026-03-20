"""
DAG Gold — Tablas unificadas y canonicalizadas.

Lee todos los archivos Parquet de la capa Silver y produce dos tablas Gold
con esquema canónico listas para consumo en BI o análisis:

  gold/{prefix}/gacetas/{ds}.parquet
    Contenido congresual de todos los estados + federal (gacetas, iniciativas,
    votaciones, dictámenes, senado).

  gold/{prefix}/po/{ds}.parquet
    Periódicos oficiales de todos los estados + DOF federal.

Esquema canónico:
  _estado            — entidad federativa o "federal"
  _fuente            — nombre del cliente/fuente
  _fecha_extraccion  — fecha de extracción (ds)
  titulo             — título o descripción del documento
  fecha              — fecha del documento
  url_pdf            — URL al PDF
  numero             — número de edición, expediente o ID

Corre diariamente a las 2 PM, 2 horas después del Silver nacional (12 PM)
y 4 horas después del Silver de estados (lunes 10 AM → Gold lunes 2 PM).
"""

from __future__ import annotations

import sys
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from airflow.models import Variable

sys.path.insert(0, os.path.dirname(__file__))

from utils.gold import canonicalize, list_silver_keys, read_silver, write_gold

S3_BUCKET = Variable.get("LEGISMEX_S3_BUCKET", default_var="my-legismex-bucket")
S3_PREFIX = Variable.get("LEGISMEX_S3_PREFIX", default_var="legismex")

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def _is_po_key(key: str) -> bool:
    """True si la clave Silver corresponde a un Periódico Oficial o DOF."""
    return "/po/" in key or "/dof/" in key


@dag(
    dag_id="legismex_gold",
    description="Gold — unificación y canonicalización de todas las fuentes legislativas",
    schedule="0 14 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "gold"],
)
def gold_dag():

    @task()
    def gold_gacetas(ds: str = None) -> str:
        """Une todos los Silver de gaceta/congreso en una tabla Gold canónica."""
        all_keys = list_silver_keys(S3_BUCKET, f"silver/{S3_PREFIX}/", ds)
        keys = [k for k in all_keys if not _is_po_key(k)]

        frames = []
        for key in keys:
            df = read_silver(S3_BUCKET, key)
            if not df.empty:
                frames.append(canonicalize(df))

        unified = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        return write_gold(unified, S3_BUCKET, f"gold/{S3_PREFIX}/gacetas/{ds}.parquet")

    @task()
    def gold_po(ds: str = None) -> str:
        """Une todos los Silver de PO + DOF en una tabla Gold canónica."""
        all_keys = list_silver_keys(S3_BUCKET, f"silver/{S3_PREFIX}/", ds)
        keys = [k for k in all_keys if _is_po_key(k)]

        frames = []
        for key in keys:
            df = read_silver(S3_BUCKET, key)
            if not df.empty:
                frames.append(canonicalize(df))

        unified = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        return write_gold(unified, S3_BUCKET, f"gold/{S3_PREFIX}/po/{ds}.parquet")

    gold_gacetas()
    gold_po()


gold_dag()
