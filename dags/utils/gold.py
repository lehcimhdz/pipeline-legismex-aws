"""
Utilidades para la capa Gold del pipeline legismex.

Responsabilidades:
  - Descubrir archivos Silver en S3 por fecha
  - Canonicalizar DataFrames de distintas fuentes a esquema unificado
  - Escribir Parquet Gold en S3

Esquema canónico:
  _estado, _fuente, _fecha_extraccion, titulo, fecha, url_pdf, numero
"""

from __future__ import annotations

import logging
from io import BytesIO

import boto3
import pandas as pd

log = logging.getLogger(__name__)

# Columnas candidatas por campo canónico (se usa la primera no-nula)
_TITULO_COLS = ["titulo", "descripcion", "asunto", "nombre", "punto_titulo", "expediente", "pdf_filename", "sumario"]
_FECHA_COLS = ["fecha", "fecha_iso", "fecha_presentacion", "fecha_presentada", "sesion_fecha", "fecha_publicacion", "fecha_edicion"]
_URL_PDF_COLS = ["url_pdf", "url", "gaceta_pdf", "url_ejemplar", "link_pdf", "url_detalle", "url_abierto", "url_gaceta", "pdf_url", "url_documento"]
_NUMERO_COLS = ["numero", "id", "id_newspaper", "id_sumario", "expediente", "sesion_id", "numero_agenda"]


def _coalesce(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    """Devuelve la primera columna no-nula de entre las candidatas."""
    result = pd.Series([None] * len(df), index=df.index, dtype=object)
    for col in reversed(cols):
        if col in df.columns:
            result = df[col].where(df[col].notna(), result)
    return result


def canonicalize(df: pd.DataFrame) -> pd.DataFrame:
    """Mapea un DataFrame Silver al esquema canónico Gold."""
    gold = pd.DataFrame()
    for meta_col in ("_estado", "_fuente", "_fecha_extraccion"):
        gold[meta_col] = df[meta_col] if meta_col in df.columns else None
    gold["titulo"] = _coalesce(df, _TITULO_COLS)
    gold["fecha"] = _coalesce(df, _FECHA_COLS)
    gold["url_pdf"] = _coalesce(df, _URL_PDF_COLS)
    gold["numero"] = _coalesce(df, _NUMERO_COLS)
    return gold


def list_silver_keys(bucket: str, silver_root: str, ds: str) -> list[str]:
    """Lista todas las claves S3 Silver que corresponden a una fecha dada."""
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=silver_root):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(f"{ds}.parquet"):
                keys.append(obj["Key"])
    log.info("Silver keys encontrados para %s: %d", ds, len(keys))
    return keys


def read_silver(bucket: str, key: str) -> pd.DataFrame:
    """Lee un Parquet Silver desde S3."""
    s3 = boto3.client("s3")
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return pd.read_parquet(BytesIO(obj["Body"].read()))
    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            log.warning("Silver no encontrado: s3://%s/%s", bucket, key)
            return pd.DataFrame()
        raise


def write_gold(df: pd.DataFrame, bucket: str, key: str) -> str:
    """Escribe un DataFrame Gold como Parquet en S3."""
    if df.empty:
        log.warning("DataFrame vacío, omitiendo escritura Gold: %s", key)
        return f"s3://{bucket}/{key} (vacío)"
    buf = BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    s3_path = f"s3://{bucket}/{key}"
    log.info("Gold escrito: %s (%d filas)", s3_path, len(df))
    return s3_path
