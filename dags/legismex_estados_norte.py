"""
Pipeline de extracción de datos legislativos — Estados del Norte/Occidente.

Estados cubiertos:
  - Baja California (BC) — Congreso
  - Baja California Sur (BCS) — PO
  - Sonora — Congreso y PO
  - Sinaloa — Congreso y PO
  - Durango — Congreso y PO
  - Zacatecas — Congreso y PO
  - Aguascalientes — Congreso
  - Jalisco — Congreso y PO
  - Colima — Congreso
  - Nayarit — PO
  - Nuevo León — Congreso y PO
  - Tamaulipas — Congreso y PO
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
    dag_id="legismex_estados_norte",
    description="Extrae datos legislativos de los estados del norte/occidente de México",
    schedule="0 7 * * 1",  # Cada lunes a las 7 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "estados", "norte"],
)
def estados_norte_dag():

    # -----------------------------------------------------------------------
    # Baja California
    # -----------------------------------------------------------------------
    with TaskGroup("baja_california") as tg_bc:

        @task(task_id="extract_bc_gaceta")
        def extract_bc_gaceta() -> list[dict]:
            import asyncio
            from legismex import BcCongresoClient
            client = BcCongresoClient()
            iniciativas = asyncio.run(client.a_obtener_iniciativas(max_paginas=1))
            return [i.model_dump() for i in iniciativas]

        @task(task_id="load_bc_gaceta")
        def load_bc_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("baja_california", "gaceta", ds))

        load_bc_gaceta(extract_bc_gaceta())

    # -----------------------------------------------------------------------
    # Baja California Sur (solo PO — async)
    # -----------------------------------------------------------------------
    with TaskGroup("baja_california_sur") as tg_bcs:

        @task(task_id="extract_bcs_po")
        def extract_bcs_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import BcsPoClient
            client = BcsPoClient()
            year = datetime.strptime(ds, "%Y-%m-%d").year
            ediciones = asyncio.run(client.a_obtener_ediciones(year))
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_bcs_po")
        def load_bcs_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("baja_california_sur", "po", ds))

        load_bcs_po(extract_bcs_po())

    # -----------------------------------------------------------------------
    # Sonora
    # -----------------------------------------------------------------------
    with TaskGroup("sonora") as tg_sonora:

        @task(task_id="extract_sonora_gaceta")
        def extract_sonora_gaceta() -> list[dict]:
            from legismex import SonoraClient
            client = SonoraClient()
            gacetas = client.buscar(legislatura="LXIV")
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_sonora_gaceta")
        def load_sonora_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("sonora", "gaceta", ds))

        @task(task_id="extract_sonora_po")
        def extract_sonora_po(ds: str = None) -> list[dict]:
            from legismex import SonoraPoClient
            client = SonoraPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            resultado = client.obtener_ediciones(anio=dt.year, mes=dt.month)
            return [e.model_dump() for e in resultado.ediciones]

        @task(task_id="load_sonora_po")
        def load_sonora_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("sonora", "po", ds))

        load_sonora_gaceta(extract_sonora_gaceta())
        load_sonora_po(extract_sonora_po())

    # -----------------------------------------------------------------------
    # Sinaloa
    # -----------------------------------------------------------------------
    with TaskGroup("sinaloa") as tg_sinaloa:

        @task(task_id="extract_sinaloa_gaceta")
        def extract_sinaloa_gaceta() -> list[dict]:
            from legismex import SinaloaClient
            client = SinaloaClient()
            iniciativas = client.obtener_iniciativas("65")
            return [{"tipo": "iniciativa", **i.model_dump()} for i in iniciativas]

        @task(task_id="load_sinaloa_gaceta")
        def load_sinaloa_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("sinaloa", "gaceta", ds))

        @task(task_id="extract_sinaloa_po")
        def extract_sinaloa_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import SinaloaPoClient
            client = SinaloaPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            ediciones = asyncio.run(client.a_buscar_mes(dt.year, dt.month))
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_sinaloa_po")
        def load_sinaloa_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("sinaloa", "po", ds))

        load_sinaloa_gaceta(extract_sinaloa_gaceta())
        load_sinaloa_po(extract_sinaloa_po())

    # -----------------------------------------------------------------------
    # Durango
    # -----------------------------------------------------------------------
    with TaskGroup("durango") as tg_durango:

        @task(task_id="extract_durango_gaceta")
        def extract_durango_gaceta() -> list[dict]:
            import asyncio
            from legismex import DurangoGacetaClient
            client = DurangoGacetaClient()
            gacetas = asyncio.run(client.a_obtener_todas())
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_durango_gaceta")
        def load_durango_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("durango", "gaceta", ds))

        @task(task_id="extract_durango_po")
        def extract_durango_po() -> list[dict]:
            import asyncio
            from legismex import DurangoPoClient
            client = DurangoPoClient()
            ediciones = asyncio.run(client.a_obtener_ediciones(pagina=1))
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_durango_po")
        def load_durango_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("durango", "po", ds))

        load_durango_gaceta(extract_durango_gaceta())
        load_durango_po(extract_durango_po())

    # -----------------------------------------------------------------------
    # Zacatecas
    # -----------------------------------------------------------------------
    with TaskGroup("zacatecas") as tg_zacatecas:

        @task(task_id="extract_zacatecas_gaceta")
        def extract_zacatecas_gaceta() -> list[dict]:
            from legismex import ZacatecasClient
            client = ZacatecasClient()
            gacetas = client.obtener_gacetas()
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_zacatecas_gaceta")
        def load_zacatecas_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("zacatecas", "gaceta", ds))

        @task(task_id="extract_zacatecas_po")
        def extract_zacatecas_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import ZacatecasPoClient
            client = ZacatecasPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            fecha_ini = f"{dt.year}-{dt.month:02d}-01"
            fecha_fin = ds
            ediciones = asyncio.run(
                client.a_obtener_ediciones(fecha_inicial=fecha_ini, fecha_final=fecha_fin)
            )
            return [e.model_dump() for e in ediciones]

        @task(task_id="load_zacatecas_po")
        def load_zacatecas_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("zacatecas", "po", ds))

        load_zacatecas_gaceta(extract_zacatecas_gaceta())
        load_zacatecas_po(extract_zacatecas_po())

    # -----------------------------------------------------------------------
    # Aguascalientes
    # -----------------------------------------------------------------------
    with TaskGroup("aguascalientes") as tg_ags:

        @task(task_id="extract_aguascalientes_gaceta")
        def extract_aguascalientes_gaceta() -> list[dict]:
            from legismex import AguascalientesClient
            client = AguascalientesClient()
            promociones = client.listar_todas(legislatura="LXVI")
            return [p.model_dump() for p in promociones]

        @task(task_id="load_aguascalientes_gaceta")
        def load_aguascalientes_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("aguascalientes", "gaceta", ds))

        load_aguascalientes_gaceta(extract_aguascalientes_gaceta())

    # -----------------------------------------------------------------------
    # Jalisco
    # -----------------------------------------------------------------------
    with TaskGroup("jalisco") as tg_jalisco:

        @task(task_id="extract_jalisco_gaceta")
        def extract_jalisco_gaceta(ds: str = None) -> list[dict]:
            from legismex.jalisco import JaliscoClient
            client = JaliscoClient()
            eventos = client.obtener_eventos_por_fecha(ds)
            rows = []
            for evt in eventos:
                for pt in evt.puntos_orden:
                    for doc in pt.documentos:
                        rows.append({
                            "evento_id": evt.id_evento,
                            "evento_tipo": evt.tipo,
                            "evento_titulo": evt.titulo,
                            "punto_titulo": pt.titulo,
                            **doc.model_dump(),
                        })
            return rows

        @task(task_id="load_jalisco_gaceta")
        def load_jalisco_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("jalisco", "gaceta", ds))

        @task(task_id="extract_jalisco_po")
        def extract_jalisco_po() -> list[dict]:
            from legismex.jalisco_po import JaliscoPoClient
            client = JaliscoPoClient()
            paginacion = client.buscar_ediciones(elementos_por_pagina=50)
            rows = []
            for resumen in paginacion.items:
                detalle = client.obtener_edicion(resumen.id_newspaper)
                row = resumen.model_dump()
                row["link_pdf"] = detalle.link
                rows.append(row)
            return rows

        @task(task_id="load_jalisco_po")
        def load_jalisco_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("jalisco", "po", ds))

        load_jalisco_gaceta(extract_jalisco_gaceta())
        load_jalisco_po(extract_jalisco_po())

    # -----------------------------------------------------------------------
    # Colima
    # -----------------------------------------------------------------------
    with TaskGroup("colima") as tg_colima:

        @task(task_id="extract_colima_gaceta")
        def extract_colima_gaceta() -> list[dict]:
            import asyncio
            from legismex.colima import ColimaClient
            client = ColimaClient()

            async def _fetch():
                decretos = await client.a_obtener_decretos(
                    legislatura_id=61, legislatura_nombre="LXI Legislatura"
                )
                iniciativas = await client.a_obtener_iniciativas(
                    legislatura_id=61, legislatura_nombre="LXI Legislatura"
                )
                rows = [{"tipo": "decreto", **d.model_dump()} for d in decretos]
                rows += [{"tipo": "iniciativa", **i.model_dump()} for i in iniciativas]
                return rows

            return asyncio.run(_fetch())

        @task(task_id="load_colima_gaceta")
        def load_colima_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("colima", "gaceta", ds))

        load_colima_gaceta(extract_colima_gaceta())

    # -----------------------------------------------------------------------
    # Nayarit (solo PO — async)
    # -----------------------------------------------------------------------
    with TaskGroup("nayarit") as tg_nayarit:

        @task(task_id="extract_nayarit_po")
        def extract_nayarit_po(ds: str = None) -> list[dict]:
            import asyncio
            from legismex import NayaritPoClient
            client = NayaritPoClient()
            resultado = asyncio.run(client.a_buscar_por_fecha(ds))
            log.info("Nayarit PO %s: %d publicaciones", ds, resultado.total)
            return [p.model_dump() for p in resultado.publicaciones]

        @task(task_id="load_nayarit_po")
        def load_nayarit_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("nayarit", "po", ds))

        load_nayarit_po(extract_nayarit_po())

    # -----------------------------------------------------------------------
    # Nuevo León
    # -----------------------------------------------------------------------
    with TaskGroup("nuevo_leon") as tg_nl:

        @task(task_id="extract_nuevo_leon_gaceta")
        def extract_nuevo_leon_gaceta() -> list[dict]:
            from legismex.nuevoleon import NuevoLeonClient
            client = NuevoLeonClient()
            iniciativas = client.obtener_iniciativas(legislatura="LXXVII")
            return [i.model_dump() for i in iniciativas]

        @task(task_id="load_nuevo_leon_gaceta")
        def load_nuevo_leon_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("nuevo_leon", "gaceta", ds))

        @task(task_id="extract_nuevo_leon_po")
        def extract_nuevo_leon_po() -> list[dict]:
            from legismex.nuevoleon_po import NuevoLeonPoClient
            client = NuevoLeonPoClient()
            ediciones = client.obtener_ediciones_recientes()
            rows = []
            for e in ediciones:
                row = e.model_dump()
                row.pop("urls_pdf", None)
                for idx, url in enumerate(e.urls_pdf, 1):
                    rows.append({**row, "parte": idx, "url_pdf": url})
            return rows

        @task(task_id="load_nuevo_leon_po")
        def load_nuevo_leon_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("nuevo_leon", "po", ds))

        load_nuevo_leon_gaceta(extract_nuevo_leon_gaceta())
        load_nuevo_leon_po(extract_nuevo_leon_po())

    # -----------------------------------------------------------------------
    # Tamaulipas
    # -----------------------------------------------------------------------
    with TaskGroup("tamaulipas") as tg_tamps:

        @task(task_id="extract_tamaulipas_gaceta")
        def extract_tamaulipas_gaceta() -> list[dict]:
            from legismex import TamaulipasClient
            client = TamaulipasClient()
            gacetas = client.obtener_gacetas()
            return [g.model_dump() for g in gacetas]

        @task(task_id="load_tamaulipas_gaceta")
        def load_tamaulipas_gaceta(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tamaulipas", "gaceta", ds))

        @task(task_id="extract_tamaulipas_po")
        def extract_tamaulipas_po(ds: str = None) -> list[dict]:
            from legismex import TamaulipasPoClient
            client = TamaulipasPoClient()
            dt = datetime.strptime(ds, "%Y-%m-%d")
            ediciones = client.obtener_ediciones(anio=dt.year, mes=dt.month)
            rows = []
            for e in ediciones:
                for doc in e.documentos:
                    rows.append({
                        "fecha": str(e.fecha),
                        "tomo": e.tomo,
                        "numero": e.numero,
                        **doc.model_dump(),
                    })
            return rows

        @task(task_id="load_tamaulipas_po")
        def load_tamaulipas_po(data: list[dict], ds: str = None) -> str:
            return _upload_to_s3(data, _s3_key("tamaulipas", "po", ds))

        load_tamaulipas_gaceta(extract_tamaulipas_gaceta())
        load_tamaulipas_po(extract_tamaulipas_po())


estados_norte_dag()
