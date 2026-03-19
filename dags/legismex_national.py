"""
Pipeline de extracción de datos legislativos mexicanos usando legismex.

Fuentes cubiertas:
  - Gaceta Parlamentaria (Cámara de Diputados): periodos, votaciones, iniciativas, dictámenes
  - Gaceta del Senado: documentos del día
  - Diario Oficial de la Federación (DOF): edición del día

Los datos se guardan en S3 como JSON particionado por fecha.

IMPORTANTE: Los servidores del gobierno mexicano bloquean IPs extranjeras (geo-bloqueo).
Si ejecutas este pipeline en AWS, necesitas enrutar las solicitudes a través de
un proxy residencial mexicano o un servidor en México.
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
# Estas variables se configuran en la UI de Airflow → Admin → Variables
# o como variables de entorno con el prefijo AIRFLOW_VAR_
S3_BUCKET = Variable.get("LEGISMEX_S3_BUCKET", default_var="my-legismex-bucket")
S3_PREFIX = Variable.get("LEGISMEX_S3_PREFIX", default_var="raw/legismex")
LEGISLATURA = Variable.get("LEGISMEX_LEGISLATURA", default_var="66")

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _upload_to_s3(data: list[dict], s3_key: str) -> str:
    """Sube una lista de diccionarios a S3 como JSON Lines (ndjson)."""
    import boto3

    body = "\n".join(json.dumps(row, ensure_ascii=False, default=str) for row in data)
    boto3.client("s3").put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    s3_path = f"s3://{S3_BUCKET}/{s3_key}"
    log.info("Subidos %d registros a %s", len(data), s3_path)
    return s3_path


def _s3_key(source: str, entity: str, ds: str) -> str:
    """Genera una clave S3 particionada por fecha: raw/legismex/source/entity/YYYY-MM-DD.ndjson"""
    return f"{S3_PREFIX}/{source}/{entity}/{ds}.ndjson"


# ---------------------------------------------------------------------------
# DAG: Gaceta Parlamentaria (Cámara de Diputados)
# ---------------------------------------------------------------------------

@dag(
    dag_id="legismex_gaceta_diputados",
    description="Extrae votaciones, iniciativas y dictámenes de la Gaceta Parlamentaria",
    schedule="0 8 * * *",  # Cada día a las 8 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "diputados", "extraccion"],
)
def gaceta_diputados_dag():

    @task()
    def extract_periodos(ds: str = None) -> list[dict]:
        """Obtiene todos los periodos legislativos disponibles."""
        from legismex.gaceta import GacetaClient

        client = GacetaClient()
        periodos = client.get_periodos_votacion()
        data = [p.model_dump() for p in periodos]
        log.info("Periodos encontrados: %d", len(data))
        return data

    @task()
    def load_periodos(periodos: list[dict], ds: str = None) -> str:
        """Guarda los periodos en S3."""
        return _upload_to_s3(periodos, _s3_key("gaceta", "periodos", ds))

    @task()
    def extract_votaciones(periodos: list[dict], ds: str = None) -> list[dict]:
        """Extrae las votaciones del periodo más reciente."""
        from legismex.gaceta import GacetaClient

        if not periodos:
            log.warning("No hay periodos disponibles.")
            return []

        client = GacetaClient()
        ultimo_periodo = periodos[0]
        url_base = ultimo_periodo["url_base"]

        log.info("Extrayendo votaciones de: %s", ultimo_periodo.get("nombre"))
        votaciones = client.get_votaciones_por_periodo(url_base)
        data = [v.model_dump() for v in votaciones]
        log.info("Votaciones encontradas: %d", len(data))
        return data

    @task()
    def load_votaciones(votaciones: list[dict], ds: str = None) -> str:
        """Guarda las votaciones en S3."""
        return _upload_to_s3(votaciones, _s3_key("gaceta", "votaciones", ds))

    @task()
    def extract_iniciativas(ds: str = None) -> list[dict]:
        """Extrae todas las iniciativas de la legislatura configurada."""
        from legismex.gaceta import GacetaClient

        client = GacetaClient()
        iniciativas = client.obtener_iniciativas(legislatura=LEGISLATURA, origen="T")
        data = [i.model_dump() for i in iniciativas]
        log.info("Iniciativas encontradas: %d", len(data))
        return data

    @task()
    def load_iniciativas(iniciativas: list[dict], ds: str = None) -> str:
        """Guarda las iniciativas en S3."""
        return _upload_to_s3(iniciativas, _s3_key("gaceta", "iniciativas", ds))

    @task()
    def extract_dictamenes(ds: str = None) -> list[dict]:
        """Extrae dictámenes de la legislatura configurada."""
        from legismex.gaceta import GacetaClient

        client = GacetaClient()
        # Búsqueda amplia con cadena vacía para obtener todos los disponibles
        dictamenes = client.buscar_dictamenes(legislatura=LEGISLATURA, palabra_clave="")
        data = [d.model_dump() for d in dictamenes]
        log.info("Dictámenes encontrados: %d", len(data))
        return data

    @task()
    def load_dictamenes(dictamenes: list[dict], ds: str = None) -> str:
        """Guarda los dictámenes en S3."""
        return _upload_to_s3(dictamenes, _s3_key("gaceta", "dictamenes", ds))

    # --- Definición del flujo ---
    periodos = extract_periodos()
    load_periodos(periodos)

    votaciones = extract_votaciones(periodos)
    load_votaciones(votaciones)

    iniciativas = extract_iniciativas()
    load_iniciativas(iniciativas)

    dictamenes = extract_dictamenes()
    load_dictamenes(dictamenes)


gaceta_diputados_dag()


# ---------------------------------------------------------------------------
# DAG: Gaceta del Senado
# ---------------------------------------------------------------------------

@dag(
    dag_id="legismex_senado",
    description="Extrae la Gaceta diaria del Senado de la República",
    schedule="0 9 * * *",  # Cada día a las 9 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "senado", "extraccion"],
)
def senado_dag():

    @task()
    def extract_gaceta_del_dia(ds: str = None) -> dict:
        """Descarga la Gaceta del Senado del día actual."""
        from legismex.senado import SenadoClient

        client = SenadoClient()
        gaceta = client.obtener_gaceta_del_dia(legislatura=LEGISLATURA)

        data = {
            "titulo_edicion": gaceta.titulo_edicion,
            "documentos": [doc.model_dump() for doc in gaceta.documentos],
        }
        log.info(
            "Gaceta Senado '%s' — %d documentos",
            data["titulo_edicion"],
            len(data["documentos"]),
        )
        return data

    @task()
    def load_gaceta_del_dia(gaceta: dict, ds: str = None) -> str:
        """Guarda la Gaceta del Senado en S3."""
        documentos = gaceta.get("documentos", [])
        # Adjuntamos metadata de la edición a cada documento
        for doc in documentos:
            doc["titulo_edicion"] = gaceta.get("titulo_edicion")
            doc["fecha_extraccion"] = ds
        return _upload_to_s3(documentos, _s3_key("senado", "gaceta_del_dia", ds))

    gaceta = extract_gaceta_del_dia()
    load_gaceta_del_dia(gaceta)


senado_dag()


# ---------------------------------------------------------------------------
# DAG: Diario Oficial de la Federación (DOF)
# ---------------------------------------------------------------------------

@dag(
    dag_id="legismex_dof",
    description="Extrae la edición diaria del Diario Oficial de la Federación",
    schedule="0 10 * * *",  # Cada día a las 10 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "dof", "extraccion"],
)
def dof_dag():

    @task()
    def extract_edicion_del_dia(ds: str = None) -> list[dict]:
        """Descarga los documentos publicados hoy en el DOF."""
        from legismex.dof import DofClient

        client = DofClient()
        edicion = client.obtener_edicion_del_dia()

        data = []
        for doc in edicion.documentos:
            row = doc.model_dump()
            row["fecha_edicion"] = str(edicion.fecha)
            data.append(row)

        log.info("DOF %s — %d documentos", edicion.fecha, len(data))
        return data

    @task()
    def load_edicion_del_dia(documentos: list[dict], ds: str = None) -> str:
        """Guarda la edición del DOF en S3."""
        return _upload_to_s3(documentos, _s3_key("dof", "edicion_del_dia", ds))

    documentos = extract_edicion_del_dia()
    load_edicion_del_dia(documentos)


dof_dag()
