"""
Tests para dags/utils/silver.py

Cubre:
  - read_bronze: archivo normal, vacío, clave inexistente
  - write_silver: escritura normal, DataFrame vacío, conversión datetime
  - common_transform: normalización strings, parseo fechas, fill_nulls, metadata, dedup
  - _auto_date_cols: detección automática de columnas de fecha
  - silver_key / silver_key_nacional: generación de rutas S3
"""

import json
from io import BytesIO
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

# Añadir dags/ al path para importar utils sin instalar como paquete
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.silver import (
    _auto_date_cols,
    common_transform,
    read_bronze,
    silver_key,
    silver_key_nacional,
    write_silver,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _ndjson_body(records: list[dict]) -> bytes:
    return "\n".join(json.dumps(r) for r in records).encode()


def _make_s3_client(body: bytes | None = None, error_code: str | None = None):
    """Devuelve un mock de boto3.client('s3') configurado."""
    client = MagicMock()
    if error_code:
        from botocore.exceptions import ClientError
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": error_code, "Message": "test"}}, "GetObject"
        )
        # Para que `s3.exceptions.ClientError` funcione en el código fuente
        client.exceptions.ClientError = ClientError
    else:
        resp = {"Body": MagicMock(read=MagicMock(return_value=body))}
        client.get_object.return_value = resp
        client.exceptions.ClientError = type(
            "ClientError", (Exception,), {"response": {"Error": {"Code": ""}}}
        )
    return client


# ---------------------------------------------------------------------------
# read_bronze
# ---------------------------------------------------------------------------

class TestReadBronze:
    def test_returns_dataframe_with_records(self):
        records = [{"id": 1, "titulo": "Ley A"}, {"id": 2, "titulo": "Ley B"}]
        body = _ndjson_body(records)
        client = _make_s3_client(body=body)

        with patch("utils.silver.boto3.client", return_value=client):
            df = read_bronze("mi-bucket", "raw/legismex/test/2024-01-01.ndjson")

        assert isinstance(df, pd.DataFrame)
        assert len(df) == 2
        assert list(df["titulo"]) == ["Ley A", "Ley B"]

    def test_empty_file_returns_empty_dataframe(self):
        client = _make_s3_client(body=b"")

        with patch("utils.silver.boto3.client", return_value=client):
            df = read_bronze("mi-bucket", "raw/legismex/test/2024-01-01.ndjson")

        assert isinstance(df, pd.DataFrame)
        assert df.empty

    def test_missing_key_returns_empty_dataframe(self):
        from botocore.exceptions import ClientError

        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject"
        )
        client.exceptions.ClientError = ClientError

        with patch("utils.silver.boto3.client", return_value=client):
            df = read_bronze("mi-bucket", "raw/legismex/noexiste/2024-01-01.ndjson")

        assert df.empty

    def test_other_s3_error_is_raised(self):
        from botocore.exceptions import ClientError

        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}}, "GetObject"
        )
        client.exceptions.ClientError = ClientError

        with patch("utils.silver.boto3.client", return_value=client):
            with pytest.raises(ClientError):
                read_bronze("mi-bucket", "raw/legismex/test/2024-01-01.ndjson")

    def test_skips_blank_lines(self):
        body = b'{"id": 1}\n\n{"id": 2}\n   \n'
        client = _make_s3_client(body=body)

        with patch("utils.silver.boto3.client", return_value=client):
            df = read_bronze("bucket", "key")

        assert len(df) == 2


# ---------------------------------------------------------------------------
# write_silver
# ---------------------------------------------------------------------------

class TestWriteSilver:
    def test_writes_parquet_and_returns_s3_path(self):
        df = pd.DataFrame({"col": [1, 2, 3]})
        client = MagicMock()

        with patch("utils.silver.boto3.client", return_value=client):
            result = write_silver(df, "bucket", "silver/prefix/test/2024-01-01.parquet")

        assert result == "s3://bucket/silver/prefix/test/2024-01-01.parquet"
        client.put_object.assert_called_once()
        call_kwargs = client.put_object.call_args.kwargs
        assert call_kwargs["Bucket"] == "bucket"
        assert call_kwargs["ContentType"] == "application/octet-stream"

    def test_empty_dataframe_skips_write(self):
        client = MagicMock()

        with patch("utils.silver.boto3.client", return_value=client):
            result = write_silver(pd.DataFrame(), "bucket", "silver/test.parquet")

        assert "(vacío)" in result
        client.put_object.assert_not_called()

    def test_datetime_columns_converted_to_string(self):
        df = pd.DataFrame({
            "fecha": pd.to_datetime(["2024-01-01", "2024-01-02"]),
            "valor": [1, 2],
        })
        client = MagicMock()

        with patch("utils.silver.boto3.client", return_value=client):
            write_silver(df, "bucket", "key")

        # La columna fecha debe haberse convertido a str antes de serializar
        assert df["fecha"].dtype == object


# ---------------------------------------------------------------------------
# _auto_date_cols
# ---------------------------------------------------------------------------

class TestAutoDateCols:
    def test_detects_fecha(self):
        df = pd.DataFrame({"fecha": ["2024-01-01"], "titulo": ["x"]})
        assert "fecha" in _auto_date_cols(df)
        assert "titulo" not in _auto_date_cols(df)

    def test_detects_multiple_keywords(self):
        df = pd.DataFrame({
            "fecha_presentacion": ["2024-01-01"],
            "date_publicado": ["2024-01-01"],
            "sesion": ["123"],
            "id": [1],
        })
        detected = _auto_date_cols(df)
        assert "fecha_presentacion" in detected
        assert "date_publicado" in detected
        assert "sesion" in detected
        assert "id" not in detected

    def test_ignores_non_object_columns(self):
        df = pd.DataFrame({"fecha": pd.to_datetime(["2024-01-01"])})
        # Ya es datetime64, no object → no debe auto-detectarse
        assert _auto_date_cols(df) == []

    def test_empty_dataframe(self):
        assert _auto_date_cols(pd.DataFrame()) == []


# ---------------------------------------------------------------------------
# common_transform
# ---------------------------------------------------------------------------

class TestCommonTransform:
    def _base_df(self):
        return pd.DataFrame({
            "titulo": ["  Ley A  ", "", "None", "N/A", "Ley E"],
            "fecha": ["2024-01-01", "2024-01-02", None, "2024-01-04", "2024-01-05"],
            "url": ["http://a.com", "http://b.com", "http://c.com", "http://d.com", "http://e.com"],
        })

    def test_string_normalization_strips_whitespace(self):
        df = self._base_df()
        result = common_transform(df, "federal", "dof", "2024-01-05")
        assert result.loc[0, "titulo"] == "Ley A"

    def test_string_normalization_replaces_empty_with_nan(self):
        df = self._base_df()
        result = common_transform(df, "federal", "dof", "2024-01-05")
        assert pd.isna(result.loc[1, "titulo"])

    def test_string_normalization_replaces_none_string(self):
        df = self._base_df()
        result = common_transform(df, "federal", "dof", "2024-01-05")
        assert pd.isna(result.loc[2, "titulo"])

    def test_string_normalization_replaces_na_string(self):
        df = self._base_df()
        result = common_transform(df, "federal", "dof", "2024-01-05")
        assert pd.isna(result.loc[3, "titulo"])

    def test_date_parsing_auto(self):
        df = self._base_df()
        result = common_transform(df, "federal", "dof", "2024-01-05")
        assert pd.api.types.is_datetime64_any_dtype(result["fecha"])

    def test_date_parsing_explicit(self):
        df = pd.DataFrame({"publicacion": ["2024-01-01", "not-a-date"]})
        result = common_transform(df, "e", "f", "2024-01-01", date_cols=["publicacion"])
        assert pd.api.types.is_datetime64_any_dtype(result["publicacion"])
        assert pd.isna(result.loc[1, "publicacion"])

    def test_metadata_columns_added(self):
        df = self._base_df()
        result = common_transform(df, "oaxaca", "gaceta", "2024-06-15")
        assert (result["_estado"] == "oaxaca").all()
        assert (result["_fuente"] == "gaceta").all()
        assert result["_fecha_extraccion"].iloc[0] == pd.Timestamp("2024-06-15")

    def test_deduplication(self):
        df = pd.DataFrame({
            "titulo": ["Ley A", "Ley A", "Ley B"],
            "fecha": ["2024-01-01", "2024-01-01", "2024-01-02"],
        })
        result = common_transform(df, "e", "f", "2024-01-02", dedup_cols=["titulo", "fecha"])
        assert len(result) == 2

    def test_fill_nulls(self):
        df = pd.DataFrame({"votos_favor": [1, None, 3]})
        result = common_transform(df, "e", "f", "2024-01-01", fill_nulls={"votos_favor": 0})
        assert result["votos_favor"].iloc[1] == 0

    def test_empty_dataframe_returned_as_is(self):
        result = common_transform(pd.DataFrame(), "e", "f", "2024-01-01")
        assert result.empty

    def test_dedup_cols_not_in_df_are_ignored(self):
        df = pd.DataFrame({"titulo": ["Ley A", "Ley A"]})
        # columna_inexistente no existe → no debe fallar
        result = common_transform(df, "e", "f", "2024-01-01", dedup_cols=["columna_inexistente"])
        assert len(result) == 2

    def test_index_reset_after_dedup(self):
        df = pd.DataFrame({
            "url": ["http://a.com", "http://a.com", "http://b.com"],
        })
        result = common_transform(df, "e", "f", "2024-01-01", dedup_cols=["url"])
        assert list(result.index) == [0, 1]


# ---------------------------------------------------------------------------
# silver_key / silver_key_nacional
# ---------------------------------------------------------------------------

class TestSilverKey:
    def test_silver_key_format(self):
        key = silver_key("legismex", "oaxaca", "gaceta", "2024-01-15")
        assert key == "silver/legismex/estados/oaxaca/gaceta/2024-01-15.parquet"

    def test_silver_key_nacional_format(self):
        key = silver_key_nacional("legismex", "dof", "ediciones", "2024-01-15")
        assert key == "silver/legismex/nacional/dof/ediciones/2024-01-15.parquet"

    def test_silver_key_uses_prefix(self):
        key = silver_key("mi-prefix", "jalisco", "po", "2025-03-01")
        assert key.startswith("silver/mi-prefix/")

    def test_silver_key_nacional_uses_fuente(self):
        key = silver_key_nacional("p", "senado", "gaceta", "2025-01-01")
        assert "/nacional/senado/" in key
