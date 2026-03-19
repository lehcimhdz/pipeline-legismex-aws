"""
Utilidades compartidas para la capa Silver del pipeline legismex.

Responsabilidades:
  - Leer NDJSON desde S3 Bronze
  - Aplicar transformaciones comunes (fechas, strings, metadata, dedup)
  - Escribir Parquet en S3 Silver
"""

from __future__ import annotations

import json
import logging
from io import BytesIO
from typing import Optional

import boto3
import pandas as pd

log = logging.getLogger(__name__)

# Palabras clave para auto-detectar columnas de fecha
_DATE_KEYWORDS = ("fecha", "date", "publicado", "presentacion", "sesion")


def read_bronze(bucket: str, key: str) -> pd.DataFrame:
    """Lee un NDJSON de S3 Bronze y lo devuelve como DataFrame."""
    s3 = boto3.client("s3")
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        raw = obj["Body"].read().decode("utf-8").strip()
        if not raw:
            log.warning("Archivo Bronze vacío: s3://%s/%s", bucket, key)
            return pd.DataFrame()
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
        return pd.DataFrame(records)
    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            log.warning("Bronze no encontrado: s3://%s/%s", bucket, key)
            return pd.DataFrame()
        raise


def write_silver(df: pd.DataFrame, bucket: str, key: str) -> str:
    """Escribe un DataFrame como Parquet en S3 Silver."""
    if df.empty:
        log.warning("DataFrame vacío, omitiendo escritura Silver: %s", key)
        return f"s3://{bucket}/{key} (vacío)"

    # Convertir columnas datetime a string para compatibilidad máxima de Parquet
    for col in df.select_dtypes(include=["datetime64[ns]", "datetimetz"]).columns:
        df[col] = df[col].astype(str)

    buf = BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    s3_path = f"s3://{bucket}/{key}"
    log.info("Silver escrito: %s (%d filas, %d cols)", s3_path, len(df), len(df.columns))
    return s3_path


def _auto_date_cols(df: pd.DataFrame) -> list[str]:
    """Detecta columnas que probablemente contienen fechas por nombre."""
    return [
        col for col in df.columns
        if any(kw in col.lower() for kw in _DATE_KEYWORDS)
        and df[col].dtype == object
    ]


def common_transform(
    df: pd.DataFrame,
    estado: str,
    fuente: str,
    ds: str,
    date_cols: Optional[list[str]] = None,
    dedup_cols: Optional[list[str]] = None,
    fill_nulls: Optional[dict] = None,
) -> pd.DataFrame:
    """
    Transformaciones estándar de Silver:

    1. Normaliza strings (strip, reemplaza vacíos/None con NaN)
    2. Parsea columnas de fecha a datetime (auto-detecta si date_cols=None)
    3. Rellena nulos específicos (fill_nulls: {col: valor})
    4. Agrega columnas de metadata (_estado, _fuente, _fecha_extraccion)
    5. Deduplica por dedup_cols (si se especifica)
    """
    if df.empty:
        return df

    df = df.copy()

    # 1. Normalizar strings
    str_cols = df.select_dtypes(include="object").columns
    for col in str_cols:
        df[col] = df[col].apply(lambda x: x.strip() if isinstance(x, str) else x)
        df[col] = df[col].replace({"": None, "None": None, "nan": None, "N/A": None, "n/a": None})

    # 2. Parsear fechas
    cols_to_parse = date_cols if date_cols is not None else _auto_date_cols(df)
    for col in cols_to_parse:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", dayfirst=False)

    # 3. Rellenar nulos específicos
    if fill_nulls:
        for col, val in fill_nulls.items():
            if col in df.columns:
                df[col] = df[col].fillna(val)

    # 4. Metadata
    df["_estado"] = estado
    df["_fuente"] = fuente
    df["_fecha_extraccion"] = pd.Timestamp(ds)

    # 5. Deduplicar
    if dedup_cols:
        valid_dedup = [c for c in dedup_cols if c in df.columns]
        if valid_dedup:
            antes = len(df)
            df = df.drop_duplicates(subset=valid_dedup, keep="first")
            eliminados = antes - len(df)
            if eliminados:
                log.info("[%s/%s] %d duplicados eliminados", estado, fuente, eliminados)

    return df.reset_index(drop=True)


def silver_key(prefix: str, estado: str, entity: str, ds: str) -> str:
    """Genera la clave S3 para Silver: silver/{prefix}/estados/{estado}/{entity}/{ds}.parquet"""
    return f"silver/{prefix}/estados/{estado}/{entity}/{ds}.parquet"


def silver_key_nacional(prefix: str, fuente: str, entity: str, ds: str) -> str:
    """Genera la clave S3 para Silver nacional: silver/{prefix}/nacional/{fuente}/{entity}/{ds}.parquet"""
    return f"silver/{prefix}/nacional/{fuente}/{entity}/{ds}.parquet"
