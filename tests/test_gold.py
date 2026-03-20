"""
Tests para dags/utils/gold.py

Cubre:
  - _coalesce: prioridad de columnas, valores nulos
  - canonicalize: mapeo al esquema canónico Gold, columnas faltantes
  - list_silver_keys: filtrado por fecha
  - read_silver: lectura normal, clave inexistente, error inesperado
  - write_gold: escritura normal, DataFrame vacío
"""

from io import BytesIO
from unittest.mock import MagicMock, patch, call

import pandas as pd
import pytest
import pyarrow as pa
import pyarrow.parquet as pq

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.gold import (
    _coalesce,
    canonicalize,
    list_silver_keys,
    read_silver,
    write_gold,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _df_to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    return buf.getvalue()


def _make_s3_client_for_read(parquet_bytes: bytes):
    client = MagicMock()
    client.get_object.return_value = {
        "Body": MagicMock(read=MagicMock(return_value=parquet_bytes))
    }
    from botocore.exceptions import ClientError
    client.exceptions.ClientError = ClientError
    return client


# ---------------------------------------------------------------------------
# _coalesce
# ---------------------------------------------------------------------------

class TestCoalesce:
    def test_returns_first_non_null_column(self):
        df = pd.DataFrame({
            "titulo": [None, "Ley B"],
            "descripcion": ["Desc A", "Desc B"],
        })
        result = _coalesce(df, ["titulo", "descripcion"])
        assert result.iloc[0] == "Desc A"   # titulo es None → usa descripcion
        assert result.iloc[1] == "Ley B"    # titulo tiene valor → lo usa

    def test_missing_columns_are_skipped(self):
        df = pd.DataFrame({"nombre": ["X", "Y"]})
        result = _coalesce(df, ["titulo", "descripcion", "nombre"])
        assert list(result) == ["X", "Y"]

    def test_all_columns_missing_returns_none(self):
        df = pd.DataFrame({"otra": [1, 2]})
        result = _coalesce(df, ["titulo", "descripcion"])
        assert result.isna().all()

    def test_first_column_wins_over_second(self):
        df = pd.DataFrame({
            "titulo": ["Primero", "Segundo"],
            "descripcion": ["Alt1", "Alt2"],
        })
        result = _coalesce(df, ["titulo", "descripcion"])
        assert list(result) == ["Primero", "Segundo"]


# ---------------------------------------------------------------------------
# canonicalize
# ---------------------------------------------------------------------------

class TestCanonicalize:
    def _silver_df(self, **extra):
        base = {
            "_estado": ["jalisco"],
            "_fuente": ["gaceta"],
            "_fecha_extraccion": ["2024-01-01"],
            "titulo": ["Iniciativa de Ley"],
            "fecha": ["2024-01-15"],
            "url_pdf": ["http://jalisco.gob.mx/gaceta.pdf"],
            "numero": ["42"],
        }
        base.update(extra)
        return pd.DataFrame(base)

    def test_canonical_columns_present(self):
        df = self._silver_df()
        gold = canonicalize(df)
        expected = {"_estado", "_fuente", "_fecha_extraccion", "titulo", "fecha", "url_pdf", "numero"}
        assert set(gold.columns) == expected

    def test_metadata_preserved(self):
        df = self._silver_df()
        gold = canonicalize(df)
        assert gold["_estado"].iloc[0] == "jalisco"
        assert gold["_fuente"].iloc[0] == "gaceta"

    def test_titulo_fallback_to_descripcion(self):
        df = pd.DataFrame({
            "_estado": ["federal"], "_fuente": ["dof"], "_fecha_extraccion": ["2024-01-01"],
            "descripcion": ["Decreto X"],
        })
        gold = canonicalize(df)
        assert gold["titulo"].iloc[0] == "Decreto X"

    def test_titulo_fallback_to_asunto(self):
        df = pd.DataFrame({
            "_estado": ["federal"], "_fuente": ["diputados"], "_fecha_extraccion": ["2024-01-01"],
            "asunto": ["Votación presupuesto"],
        })
        gold = canonicalize(df)
        assert gold["titulo"].iloc[0] == "Votación presupuesto"

    def test_url_pdf_fallback_to_url(self):
        df = pd.DataFrame({
            "_estado": ["e"], "_fuente": ["f"], "_fecha_extraccion": ["2024-01-01"],
            "url": ["http://example.com/doc.pdf"],
        })
        gold = canonicalize(df)
        assert gold["url_pdf"].iloc[0] == "http://example.com/doc.pdf"

    def test_fecha_fallback_to_fecha_presentacion(self):
        df = pd.DataFrame({
            "_estado": ["e"], "_fuente": ["f"], "_fecha_extraccion": ["2024-01-01"],
            "fecha_presentacion": ["2024-03-10"],
        })
        gold = canonicalize(df)
        assert gold["fecha"].iloc[0] == "2024-03-10"

    def test_numero_fallback_to_id(self):
        df = pd.DataFrame({
            "_estado": ["e"], "_fuente": ["f"], "_fecha_extraccion": ["2024-01-01"],
            "id": ["abc-123"],
        })
        gold = canonicalize(df)
        assert gold["numero"].iloc[0] == "abc-123"

    def test_missing_meta_cols_are_none(self):
        df = pd.DataFrame({"titulo": ["X"]})
        gold = canonicalize(df)
        assert pd.isna(gold["_estado"].iloc[0])
        assert pd.isna(gold["_fuente"].iloc[0])

    def test_all_canonical_fields_null_when_no_match(self):
        df = pd.DataFrame({"columna_rara": ["valor"]})
        gold = canonicalize(df)
        assert gold["titulo"].isna().all()
        assert gold["fecha"].isna().all()
        assert gold["url_pdf"].isna().all()
        assert gold["numero"].isna().all()

    def test_multiple_rows(self):
        df = pd.DataFrame({
            "_estado": ["jalisco", "oaxaca"],
            "_fuente": ["gaceta", "po"],
            "_fecha_extraccion": ["2024-01-01", "2024-01-01"],
            "titulo": ["Ley X", "Decreto Y"],
            "fecha": ["2024-01-01", "2024-01-02"],
            "url_pdf": ["http://a.pdf", "http://b.pdf"],
            "numero": ["1", "2"],
        })
        gold = canonicalize(df)
        assert len(gold) == 2
        assert gold["_estado"].tolist() == ["jalisco", "oaxaca"]


# ---------------------------------------------------------------------------
# list_silver_keys
# ---------------------------------------------------------------------------

class TestListSilverKeys:
    def test_returns_keys_matching_date(self):
        s3 = MagicMock()
        paginator = MagicMock()
        s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [
                {"Key": "silver/legismex/estados/jalisco/gaceta/2024-01-15.parquet"},
                {"Key": "silver/legismex/estados/oaxaca/po/2024-01-15.parquet"},
                {"Key": "silver/legismex/estados/oaxaca/po/2024-01-14.parquet"},  # distinta fecha
            ]}
        ]

        with patch("utils.gold.boto3.client", return_value=s3):
            keys = list_silver_keys("bucket", "silver/legismex", "2024-01-15")

        assert len(keys) == 2
        assert all("2024-01-15" in k for k in keys)

    def test_empty_bucket_returns_empty_list(self):
        s3 = MagicMock()
        paginator = MagicMock()
        s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [{}]  # sin Contents

        with patch("utils.gold.boto3.client", return_value=s3):
            keys = list_silver_keys("bucket", "silver/legismex", "2024-01-15")

        assert keys == []

    def test_multiple_pages(self):
        s3 = MagicMock()
        paginator = MagicMock()
        s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "silver/a/2024-01-15.parquet"}]},
            {"Contents": [{"Key": "silver/b/2024-01-15.parquet"}]},
        ]

        with patch("utils.gold.boto3.client", return_value=s3):
            keys = list_silver_keys("bucket", "silver", "2024-01-15")

        assert len(keys) == 2


# ---------------------------------------------------------------------------
# read_silver
# ---------------------------------------------------------------------------

class TestReadSilver:
    def test_returns_dataframe(self):
        df = pd.DataFrame({"titulo": ["Ley X"], "_estado": ["jalisco"]})
        client = _make_s3_client_for_read(_df_to_parquet_bytes(df))

        with patch("utils.gold.boto3.client", return_value=client):
            result = read_silver("bucket", "silver/test.parquet")

        assert isinstance(result, pd.DataFrame)
        assert "titulo" in result.columns
        assert result["titulo"].iloc[0] == "Ley X"

    def test_missing_key_returns_empty_dataframe(self):
        from botocore.exceptions import ClientError

        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject"
        )
        client.exceptions.ClientError = ClientError

        with patch("utils.gold.boto3.client", return_value=client):
            result = read_silver("bucket", "silver/noexiste.parquet")

        assert result.empty

    def test_404_returns_empty_dataframe(self):
        from botocore.exceptions import ClientError

        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "404", "Message": "Not Found"}}, "GetObject"
        )
        client.exceptions.ClientError = ClientError

        with patch("utils.gold.boto3.client", return_value=client):
            result = read_silver("bucket", "silver/noexiste.parquet")

        assert result.empty

    def test_other_error_is_raised(self):
        from botocore.exceptions import ClientError

        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}}, "GetObject"
        )
        client.exceptions.ClientError = ClientError

        with patch("utils.gold.boto3.client", return_value=client):
            with pytest.raises(ClientError):
                read_silver("bucket", "silver/protegido.parquet")


# ---------------------------------------------------------------------------
# write_gold
# ---------------------------------------------------------------------------

class TestWriteGold:
    def test_writes_parquet_and_returns_path(self):
        df = pd.DataFrame({"titulo": ["X"], "_estado": ["jalisco"]})
        client = MagicMock()

        with patch("utils.gold.boto3.client", return_value=client):
            result = write_gold(df, "bucket", "gold/legismex/gacetas/2024-01-15.parquet")

        assert result == "s3://bucket/gold/legismex/gacetas/2024-01-15.parquet"
        client.put_object.assert_called_once()
        kwargs = client.put_object.call_args.kwargs
        assert kwargs["Bucket"] == "bucket"
        assert kwargs["ContentType"] == "application/octet-stream"
        assert isinstance(kwargs["Body"], bytes)

    def test_empty_dataframe_skips_write(self):
        client = MagicMock()

        with patch("utils.gold.boto3.client", return_value=client):
            result = write_gold(pd.DataFrame(), "bucket", "gold/legismex/gacetas/2024-01-15.parquet")

        assert "(vacío)" in result
        client.put_object.assert_not_called()

    def test_body_is_valid_parquet(self):
        df = pd.DataFrame({"titulo": ["Ley A", "Decreto B"], "numero": ["1", "2"]})
        client = MagicMock()

        with patch("utils.gold.boto3.client", return_value=client):
            write_gold(df, "bucket", "gold/test.parquet")

        body = client.put_object.call_args.kwargs["Body"]
        recovered = pd.read_parquet(BytesIO(body))
        assert list(recovered["titulo"]) == ["Ley A", "Decreto B"]
