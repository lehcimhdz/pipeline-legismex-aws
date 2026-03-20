"""
Pipeline de extracción de datos legislativos — Estados del Sur/Sureste.

Estados cubiertos:
  - Chiapas — Congreso y PO
  - Veracruz — Congreso y PO
  - Tabasco — Congreso (iniciativas) y PO
  - Campeche — Congreso y PO
  - Quintana Roo — Congreso y PO
  - Yucatán — Congreso y PO
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

log = logging.getLogger(__name__)

S3_BUCKET = Variable.get("LEGISMEX_S3_BUCKET", default_var="my-legismex-bucket")
S3_PREFIX = Variable.get("LEGISMEX_S3_PREFIX", default_var="raw/legismex")

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _upload_to_s3(data: list[dict], s3_key: str) -> str:
    import boto3
    body = "\n".join(json.dumps(r, ensure_ascii=False, default=str) for r in data)
    boto3.client("s3").put_object(
        Bucket=S3_BUCKET, Key=s3_key,
        Body=body.encode("utf-8"), ContentType="application/x-ndjson",
    )
    s3_path = f"s3://{S3_BUCKET}/{s3_key}"
    log.info("Subidos %d registros a %s", len(data), s3_path)
    return s3_path


def _s3_key(estado: str, entity: str, ds: str) -> str:
    return f"{S3_PREFIX}/estados/{estado}/{entity}/{ds}.ndjson"


@dag(
    dag_id="legismex_estados_sur",
    description="Extrae datos legislativos de los estados del sur/sureste de México",
    schedule="0 7 * * 1",  # Cada lunes a las 7 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "estados", "sur"],
)
def estados_sur_dag():

    # -----------------------------------------------------------------------
    # Chiapas
    # -----------------------------------------------------------------------
    with TaskGroup("chiapas") as tg_chiapas:

        @task(task_id="extract_chiapas_gaceta")
        def extract_chiapas_gaceta() -> list[dict]:
            from legismex import ChiapasGacetaClient
            client = ChiapasGacetaClient()
            gacetas = client.obtener_gacetas()
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_chiapas_gaceta")
        def load_chiapas_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("chiapas", "gaceta", ds))

        @task(task_id="extract_chiapas_po")
        def extract_chiapas_po(ds: str = None) -> list[dict]:
            from legismex import ChiapasPoClient, ChiapasAdministracion
            client = ChiapasPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            ediciones = client.obtener_ediciones(
                admin=ChiapasAdministracion.ADMIN_2024_2030,
                anio=dt.year,
                mes=dt.month,
            )
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_chiapas_po")
        def load_chiapas_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("chiapas", "po", ds))

        load_chiapas_gaceta(extract_chiapas_gaceta())
        load_chiapas_po(extract_chiapas_po())

    # -----------------------------------------------------------------------
    # Veracruz
    # -----------------------------------------------------------------------
    with TaskGroup("veracruz") as tg_veracruz:

        @task(task_id="extract_veracruz_gaceta")
        def extract_veracruz_gaceta() -> list[dict]:
            from legismex.veracruz import VeracruzClient
            client = VeracruzClient()
            sesiones = client.obtener_gacetas()
            rows = []
            for s in sesiones:
                base = {
                    "fecha": str(s.fecha),
                    "tipo_sesion": s.tipo_sesion,
                    "periodo": s.periodo,
                    "anio_ejercicio": s.anio_ejercicio,
                    "gaceta_pdf": s.gaceta_pdf,
                    "acta_pdf": s.acta_pdf,
                    "version_estenografica_pdf": s.version_estenografica_pdf,
                }
                # Un registro por sesión (sin explotar anexos para mantener volumen manejable)
                rows.append(base)
                for anexo in s.anexos:
                    rows.append({**base, "anexo_titulo": anexo.titulo, "anexo_url_pdf": anexo.url_pdf})
            return rows

        @task(task_id="load_veracruz_gaceta")
        def load_veracruz_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("veracruz", "gaceta", ds))

        @task(task_id="extract_veracruz_po")
        def extract_veracruz_po(ds: str = None) -> list[dict]:
            from legismex.veracruz_po import VeracruzPoClient
            client = VeracruzPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            ediciones = client.obtener_ediciones(anio=dt.year, mes=dt.month)
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_veracruz_po")
        def load_veracruz_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("veracruz", "po", ds))

        load_veracruz_gaceta(extract_veracruz_gaceta())
        load_veracruz_po(extract_veracruz_po())

    # -----------------------------------------------------------------------
    # Tabasco
    # -----------------------------------------------------------------------
    with TaskGroup("tabasco") as tg_tabasco:

        @task(task_id="extract_tabasco_gaceta")
        def extract_tabasco_gaceta(ds: str = None) -> list[dict]:
            from legismex import TabascoIniciativasClient
            client = TabascoIniciativasClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            iniciativas = client.obtener_iniciativas(anio=dt.year, mes=dt.month)
            return [i.model_dump() for i in iniciativas]

        @task(task_id="load_tabasco_gaceta")
        def load_tabasco_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tabasco", "gaceta", ds))

        @task(task_id="extract_tabasco_po")
        def extract_tabasco_po() -> list[dict]:
            from legismex import TabascoPoClient
            client = TabascoPoClient()
            pubs = client.obtener_publicaciones(paginas=2)
            return [p.model_dump() for p in pubs]

        @task(task_id="load_tabasco_po")
        def load_tabasco_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tabasco", "po", ds))

        load_tabasco_gaceta(extract_tabasco_gaceta())
        load_tabasco_po(extract_tabasco_po())

    # -----------------------------------------------------------------------
    # Campeche
    # -----------------------------------------------------------------------
    with TaskGroup("campeche") as tg_campeche:

        @task(task_id="extract_campeche_gaceta")
        def extract_campeche_gaceta() -> list[dict]:
            import asyncio
            from legismex import CampecheClient
            client = CampecheClient()
            gacetas = asyncio.run(client.a_obtener_gacetas())
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_campeche_gaceta")
        def load_campeche_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("campeche", "gaceta", ds))

        @task(task_id="extract_campeche_po")
        def extract_campeche_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import CampechePoClient
            client = CampechePoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            docs = asyncio.run(client.a_obtener_publicaciones(anio=dt.year, paginas=2))
            return [d.model_dump() for d in docs]

        @task(task_id="load_campeche_po")
        def load_campeche_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("campeche", "po", ds))

        load_campeche_gaceta(extract_campeche_gaceta())
        load_campeche_po(extract_campeche_po())

    # -----------------------------------------------------------------------
    # Quintana Roo
    # -----------------------------------------------------------------------
    with TaskGroup("quintana_roo") as tg_qroo:

        @task(task_id="extract_qroo_gaceta")
        def extract_qroo_gaceta(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import QrooClient
            client = QrooClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            gacetas = asyncio.run(client.a_obtener_gacetas(anio=dt.year, mes=dt.month))
            rows = []
            for g in gacetas:
                base = {
                    "fecha_publicacion": str(g.fecha_publicacion),
                    "nomenclatura": g.nomenclatura,
                    "titulo": g.titulo,
                }
                for doc in g.documentos:
                    rows.append({**base, **doc.model_dump()})
            return rows

        @task(task_id="load_qroo_gaceta")
        def load_qroo_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("quintana_roo", "gaceta", ds))

        @task(task_id="extract_qroo_po")
        def extract_qroo_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import QrooPoClient
            client = QrooPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            pubs = asyncio.run(client.a_obtener_publicaciones(anio=dt.year, mes=dt.month))
            return [p.model_dump() for p in pubs]

        @task(task_id="load_qroo_po")
        def load_qroo_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("quintana_roo", "po", ds))

        load_qroo_gaceta(extract_qroo_gaceta())
        load_qroo_po(extract_qroo_po())

    # -----------------------------------------------------------------------
    # Yucatán
    # -----------------------------------------------------------------------
    with TaskGroup("yucatan") as tg_yucatan:

        @task(task_id="extract_yucatan_gaceta")
        def extract_yucatan_gaceta() -> list[dict]:
            from legismex import YucatanCongresoClient
            client = YucatanCongresoClient()
            iniciativas = client.obtener_iniciativas()
            rows = []
            for i in iniciativas:
                row = i.model_dump()
                row.pop("documentos", None)
                rows.append(row)
            return rows

        @task(task_id="load_yucatan_gaceta")
        def load_yucatan_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("yucatan", "gaceta", ds))

        @task(task_id="extract_yucatan_po")
        def extract_yucatan_po(ds: str = None) -> list[dict]:
            from legismex import YucatanPoClient
            client = YucatanPoClient()
            ediciones = client.obtener_ediciones_por_fecha(ds)
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_yucatan_po")
        def load_yucatan_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("yucatan", "po", ds))

        load_yucatan_gaceta(extract_yucatan_gaceta())
        load_yucatan_po(extract_yucatan_po())


estados_sur_dag()
