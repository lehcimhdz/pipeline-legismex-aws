"""
Pipeline de extracción de datos legislativos — Estados del Centro/CDMX.

Estados cubiertos:
  - Estado de México (Edomex) — Congreso y PO
  - Morelos — Congreso y PO
  - Puebla — PO (el Congreso requiere Playwright, excluido)
  - Tlaxcala — Congreso y PO
  - Hidalgo — Congreso y PO
  - Guerrero — Congreso y PO
  - Oaxaca — Congreso y PO
  - Querétaro — Congreso y PO
  - Guanajuato — Congreso y PO
  - Michoacán — Congreso y PO

Excluidos por requerir Playwright/configuración manual:
  - CdmxClient (necesita URL específica por sesión)
  - ConsejeriaClient CDMX (Playwright + pip install legismex[consejeria])
  - PueblaClient Congreso (Playwright + pip install legismex[playwright])
"""

from __future__ import annotations

import asyncio
import json
import logging
from calendar import month_name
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


# ---------------------------------------------------------------------------
# DAG: Estados Centro
# ---------------------------------------------------------------------------

@dag(
    dag_id="legismex_estados_centro",
    description="Extrae datos legislativos de los estados del centro de México",
    schedule="0 7 * * 1",  # Cada lunes a las 7 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "estados", "centro"],
)
def estados_centro_dag():

    # -----------------------------------------------------------------------
    # Estado de México (Edomex)
    # -----------------------------------------------------------------------
    with TaskGroup("edomex") as tg_edomex:

        @task(task_id="extract_edomex_gacetas")
        def extract_edomex_gacetas() -> list[dict]:
            from legismex.edomex import EdomexClient
            client = EdomexClient()
            gacetas = client.obtener_gacetas()
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_edomex_gacetas")
        def load_edomex_gacetas(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("edomex", "gacetas", ds))

        @task(task_id="extract_edomex_po")
        def extract_edomex_po() -> list[dict]:
            from legismex.edomex_po import EdomexPoClient
            client = EdomexPoClient()
            ediciones = client.obtener_ediciones_recientes()
            rows = []
            for e in ediciones:
                row = e.model_dump()
                for doc in e.documentos:
                    rows.append({**row, **doc.model_dump()})
            return rows

        @task(task_id="load_edomex_po")
        def load_edomex_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("edomex", "po", ds))

        load_edomex_gacetas(extract_edomex_gacetas())
        load_edomex_po(extract_edomex_po())

    # -----------------------------------------------------------------------
    # Morelos
    # -----------------------------------------------------------------------
    with TaskGroup("morelos") as tg_morelos:

        @task(task_id="extract_morelos_gaceta")
        def extract_morelos_gaceta() -> list[dict]:
            from legismex import MorelosClient
            client = MorelosClient()
            docs = client.obtener_documentos()
            return [d.model_dump() for d in docs]

        @task(task_id="load_morelos_gaceta")
        def load_morelos_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("morelos", "gaceta", ds))

        @task(task_id="extract_morelos_po")
        def extract_morelos_po(ds: str = None) -> list[dict]:
            from legismex import MorelosPoClient
            client = MorelosPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            items, total = client.obtener_ejemplares(anio=dt.year, mes=dt.month)
            log.info("Morelos PO %d-%02d: %d registros", dt.year, dt.month, total)
            return [e.model_dump() for e in items]

        @task(task_id="load_morelos_po")
        def load_morelos_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("morelos", "po", ds))

        load_morelos_gaceta(extract_morelos_gaceta())
        load_morelos_po(extract_morelos_po())

    # -----------------------------------------------------------------------
    # Puebla (solo PO — el Congreso requiere Playwright)
    # -----------------------------------------------------------------------
    with TaskGroup("puebla") as tg_puebla:

        @task(task_id="extract_puebla_po")
        def extract_puebla_po() -> list[dict]:
            from legismex.puebla_po import PueblaPoClient
            client = PueblaPoClient()
            paginacion = client.buscar_ediciones(rango=100, pagina=1)
            log.info("Puebla PO total: %d", paginacion.cantidad_total)
            return [e.model_dump() for e in paginacion.ediciones]

        @task(task_id="load_puebla_po")
        def load_puebla_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("puebla", "po", ds))

        load_puebla_po(extract_puebla_po())

    # -----------------------------------------------------------------------
    # Tlaxcala
    # -----------------------------------------------------------------------
    with TaskGroup("tlaxcala") as tg_tlaxcala:

        @task(task_id="extract_tlaxcala_gaceta")
        def extract_tlaxcala_gaceta() -> list[dict]:
            from legismex import TlaxcalaClient
            client = TlaxcalaClient()
            docs = client.obtener_documentos()
            return [d.model_dump() for d in docs]

        @task(task_id="load_tlaxcala_gaceta")
        def load_tlaxcala_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tlaxcala", "gaceta", ds))

        @task(task_id="extract_tlaxcala_po")
        def extract_tlaxcala_po(ds: str = None) -> list[dict]:
            from legismex import TlaxcalaPoClient
            client = TlaxcalaPoClient()
            year = datetime.strptime(ds, "%Y-%m-%d").year
            ediciones = client.obtener_ediciones(year)
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_tlaxcala_po")
        def load_tlaxcala_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tlaxcala", "po", ds))

        load_tlaxcala_gaceta(extract_tlaxcala_gaceta())
        load_tlaxcala_po(extract_tlaxcala_po())

    # -----------------------------------------------------------------------
    # Hidalgo
    # -----------------------------------------------------------------------
    with TaskGroup("hidalgo") as tg_hidalgo:

        @task(task_id="extract_hidalgo_gaceta")
        def extract_hidalgo_gaceta(ds: str = None) -> list[dict]:
            from legismex import HidalgoGacetaClient
            client = HidalgoGacetaClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            sesiones = client.obtener_sesiones(periodo=dt.year, mes=dt.month)
            rows = []
            for s in sesiones:
                detalle = client.obtener_detalle_sesion(s.session_id)
                for doc in detalle.documentos:
                    if doc.es_existente:
                        rows.append({
                            "sesion_fecha": str(s.fecha),
                            "sesion_titulo": s.titulo,
                            **doc.model_dump(),
                        })
            return rows

        @task(task_id="load_hidalgo_gaceta")
        def load_hidalgo_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("hidalgo", "gaceta", ds))

        @task(task_id="extract_hidalgo_po")
        def extract_hidalgo_po(ds: str = None) -> list[dict]:
            from datetime import date
            from legismex import HidalgoPoClient
            client = HidalgoPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d").date()
            # Últimos 7 días
            resultado = client.buscar(
                fecha_desde=date(dt.year, dt.month, 1),
                fecha_hasta=dt,
            )
            log.info("Hidalgo PO: %d ediciones", resultado.total_registros)
            return [e.model_dump() for e in resultado.ediciones]

        @task(task_id="load_hidalgo_po")
        def load_hidalgo_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("hidalgo", "po", ds))

        load_hidalgo_gaceta(extract_hidalgo_gaceta())
        load_hidalgo_po(extract_hidalgo_po())

    # -----------------------------------------------------------------------
    # Guerrero
    # -----------------------------------------------------------------------
    with TaskGroup("guerrero") as tg_guerrero:

        @task(task_id="extract_guerrero_gaceta")
        def extract_guerrero_gaceta() -> list[dict]:
            from legismex import GuerreroClient
            client = GuerreroClient()
            gacetas, total = client.obtener_gacetas(pagina=1)
            log.info("Guerrero gacetas total: %d", total)
            rows = []
            for g in gacetas:
                docs = client.obtener_documentos(g.id)
                for d in docs:
                    rows.append({**g.model_dump(), **d.model_dump()})
            return rows

        @task(task_id="load_guerrero_gaceta")
        def load_guerrero_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("guerrero", "gaceta", ds))

        @task(task_id="extract_guerrero_po")
        def extract_guerrero_po() -> list[dict]:
            from legismex import GuerreroPoClient
            client = GuerreroPoClient()
            pubs = client.obtener_publicaciones()
            return [p.model_dump() for p in pubs]

        @task(task_id="load_guerrero_po")
        def load_guerrero_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("guerrero", "po", ds))

        load_guerrero_gaceta(extract_guerrero_gaceta())
        load_guerrero_po(extract_guerrero_po())

    # -----------------------------------------------------------------------
    # Oaxaca
    # -----------------------------------------------------------------------
    with TaskGroup("oaxaca") as tg_oaxaca:

        @task(task_id="extract_oaxaca_gaceta")
        def extract_oaxaca_gaceta() -> list[dict]:
            from legismex import OaxacaClient
            client = OaxacaClient()
            gacetas = client.listar_gacetas()
            rows = []
            for g in gacetas:
                row = g.model_dump()
                row.pop("documentos", None)
                rows.append(row)
            return rows

        @task(task_id="load_oaxaca_gaceta")
        def load_oaxaca_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("oaxaca", "gaceta", ds))

        @task(task_id="extract_oaxaca_po")
        def extract_oaxaca_po(ds: str = None) -> list[dict]:
            from legismex import OaxacaPoClient
            client = OaxacaPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            ediciones = client.obtener_ediciones(tipo="Ordinario", ano=dt.year, mes=dt.month)
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_oaxaca_po")
        def load_oaxaca_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("oaxaca", "po", ds))

        load_oaxaca_gaceta(extract_oaxaca_gaceta())
        load_oaxaca_po(extract_oaxaca_po())

    # -----------------------------------------------------------------------
    # Querétaro
    # -----------------------------------------------------------------------
    with TaskGroup("queretaro") as tg_queretaro:

        @task(task_id="extract_queretaro_gaceta")
        def extract_queretaro_gaceta() -> list[dict]:
            from legismex.queretaro import QueretaroClient
            client = QueretaroClient()
            gacetas = client.obtener_gacetas()
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_queretaro_gaceta")
        def load_queretaro_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("queretaro", "gaceta", ds))

        @task(task_id="extract_queretaro_po")
        def extract_queretaro_po(ds: str = None) -> list[dict]:
            from legismex.queretaro_po import QueretaroPoClient
            client = QueretaroPoClient()
            year = datetime.strptime(ds, "%Y-%m-%d").year
            ediciones = client.obtener_ediciones_por_ano(year)
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_queretaro_po")
        def load_queretaro_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("queretaro", "po", ds))

        load_queretaro_gaceta(extract_queretaro_gaceta())
        load_queretaro_po(extract_queretaro_po())

    # -----------------------------------------------------------------------
    # Guanajuato
    # -----------------------------------------------------------------------
    with TaskGroup("guanajuato") as tg_guanajuato:

        @task(task_id="extract_guanajuato_gaceta")
        def extract_guanajuato_gaceta() -> list[dict]:
            from legismex import GuanajuatoClient
            client = GuanajuatoClient()
            iniciativas = client.obtener_iniciativas(page=1)
            puntos = client.obtener_puntos_de_acuerdo(page=1)
            rows = [{"tipo": "iniciativa", **i.model_dump()} for i in iniciativas]
            rows += [{"tipo": "punto_acuerdo", **p.model_dump()} for p in puntos]
            return rows

        @task(task_id="load_guanajuato_gaceta")
        def load_guanajuato_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("guanajuato", "gaceta", ds))

        @task(task_id="extract_guanajuato_po")
        def extract_guanajuato_po(ds: str = None) -> list[dict]:
            from legismex import GuanajuatoPoClient
            client = GuanajuatoPoClient()
            year = datetime.strptime(ds, "%Y-%m-%d").year
            resultados = client.buscar(anio=str(year))
            return [r.model_dump() for r in resultados]

        @task(task_id="load_guanajuato_po")
        def load_guanajuato_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("guanajuato", "po", ds))

        load_guanajuato_gaceta(extract_guanajuato_gaceta())
        load_guanajuato_po(extract_guanajuato_po())

    # -----------------------------------------------------------------------
    # Michoacán
    # -----------------------------------------------------------------------
    with TaskGroup("michoacan") as tg_michoacan:

        @task(task_id="extract_michoacan_gaceta")
        def extract_michoacan_gaceta() -> list[dict]:
            from legismex import MichoacanClient
            client = MichoacanClient()
            gacetas = client.obtener_gacetas(legislatura="lxxvi", page=1)
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_michoacan_gaceta")
        def load_michoacan_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("michoacan", "gaceta", ds))

        @task(task_id="extract_michoacan_po")
        def extract_michoacan_po(ds: str = None) -> list[dict]:
            from legismex import MichoacanPoClient
            client = MichoacanPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            mes_nombre = month_name[dt.month].capitalize()  # e.g. "Enero"
            archivos = client.obtener_archivos_por_fecha(dt.year, mes=mes_nombre)
            return [a.model_dump() for a in archivos]

        @task(task_id="load_michoacan_po")
        def load_michoacan_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("michoacan", "po", ds))

        load_michoacan_gaceta(extract_michoacan_gaceta())
        load_michoacan_po(extract_michoacan_po())


estados_centro_dag()
