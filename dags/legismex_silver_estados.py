"""
DAG Silver — Estados (Centro, Norte, Sur).

Lee los archivos NDJSON del Bronze y produce Parquet limpios en Silver.
Un TaskGroup por estado, agrupados por región.

Corre 3 horas después del Bronze de estados (lunes 7 AM → Silver lunes 10 AM).

Transformaciones comunes:
  - Auto-detección de columnas de fecha por nombre (contienen 'fecha', 'date', etc.)
  - Deduplicación por url_pdf cuando existe, si no por (fecha, titulo/descripcion)
  - Normalización de strings y nulos
  - Metadata: _estado, _fuente, _fecha_extraccion
"""

from __future__ import annotations

import sys
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

sys.path.insert(0, os.path.dirname(__file__))

from utils.silver import common_transform, read_bronze, silver_key, write_silver

S3_BUCKET = Variable.get("LEGISMEX_S3_BUCKET", default_var="my-legismex-bucket")
S3_PREFIX = Variable.get("LEGISMEX_S3_PREFIX", default_var="legismex")

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def _silver_task(estado: str, entity: str, ds: str, dedup_cols: list[str]) -> str:
    """Función genérica de transformación Silver para un estado/entidad."""
    bronze_key = f"raw/{S3_PREFIX}/estados/{estado}/{entity}/{ds}.ndjson"
    df = read_bronze(S3_BUCKET, bronze_key)
    df = common_transform(
        df,
        estado=estado,
        fuente=entity,
        ds=ds,
        dedup_cols=dedup_cols,
    )
    s_key = silver_key(S3_PREFIX, estado, entity, ds)
    return write_silver(df, S3_BUCKET, s_key)


@dag(
    dag_id="legismex_silver_estados",
    description="Silver — limpieza y normalización de datos legislativos de todos los estados",
    schedule="0 10 * * 1",  # Lunes 10 AM, 3h después del Bronze de estados (7 AM)
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["legismex", "silver", "estados"],
)
def silver_estados_dag():

    # ===========================================================================
    # REGIÓN CENTRO
    # ===========================================================================
    with TaskGroup("centro") as tg_centro:

        with TaskGroup("edomex"):
            @task(task_id="silver_edomex_gacetas")
            def silver_edomex_gacetas(ds: str = None) -> str:
                return _silver_task("edomex", "gacetas", ds, dedup_cols=["url_pdf", "fecha"])

            @task(task_id="silver_edomex_po")
            def silver_edomex_po(ds: str = None) -> str:
                return _silver_task("edomex", "po", ds, dedup_cols=["url_pdf"])

            silver_edomex_gacetas()
            silver_edomex_po()

        with TaskGroup("morelos"):
            @task(task_id="silver_morelos_gaceta")
            def silver_morelos_gaceta(ds: str = None) -> str:
                return _silver_task("morelos", "gaceta", ds, dedup_cols=["url_pdf", "titulo"])

            @task(task_id="silver_morelos_po")
            def silver_morelos_po(ds: str = None) -> str:
                return _silver_task("morelos", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_morelos_gaceta()
            silver_morelos_po()

        with TaskGroup("puebla"):
            @task(task_id="silver_puebla_po")
            def silver_puebla_po(ds: str = None) -> str:
                return _silver_task("puebla", "po", ds, dedup_cols=["url_pdf", "id_publicacion"])

            silver_puebla_po()

        with TaskGroup("tlaxcala"):
            @task(task_id="silver_tlaxcala_gaceta")
            def silver_tlaxcala_gaceta(ds: str = None) -> str:
                return _silver_task("tlaxcala", "gaceta", ds, dedup_cols=["url_pdf", "titulo"])

            @task(task_id="silver_tlaxcala_po")
            def silver_tlaxcala_po(ds: str = None) -> str:
                return _silver_task("tlaxcala", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_tlaxcala_gaceta()
            silver_tlaxcala_po()

        with TaskGroup("hidalgo"):
            @task(task_id="silver_hidalgo_gaceta")
            def silver_hidalgo_gaceta(ds: str = None) -> str:
                return _silver_task("hidalgo", "gaceta", ds, dedup_cols=["url", "nombre"])

            @task(task_id="silver_hidalgo_po")
            def silver_hidalgo_po(ds: str = None) -> str:
                return _silver_task("hidalgo", "po", ds, dedup_cols=["url_pdf", "nombre"])

            silver_hidalgo_gaceta()
            silver_hidalgo_po()

        with TaskGroup("guerrero"):
            @task(task_id="silver_guerrero_gaceta")
            def silver_guerrero_gaceta(ds: str = None) -> str:
                return _silver_task("guerrero", "gaceta", ds, dedup_cols=["url_pdf", "descripcion"])

            @task(task_id="silver_guerrero_po")
            def silver_guerrero_po(ds: str = None) -> str:
                return _silver_task("guerrero", "po", ds, dedup_cols=["url_pdf", "titulo"])

            silver_guerrero_gaceta()
            silver_guerrero_po()

        with TaskGroup("oaxaca"):
            @task(task_id="silver_oaxaca_gaceta")
            def silver_oaxaca_gaceta(ds: str = None) -> str:
                return _silver_task("oaxaca", "gaceta", ds, dedup_cols=["url_detalle", "numero"])

            @task(task_id="silver_oaxaca_po")
            def silver_oaxaca_po(ds: str = None) -> str:
                return _silver_task("oaxaca", "po", ds, dedup_cols=["url_pdf", "nombre"])

            silver_oaxaca_gaceta()
            silver_oaxaca_po()

        with TaskGroup("queretaro"):
            @task(task_id="silver_queretaro_gaceta")
            def silver_queretaro_gaceta(ds: str = None) -> str:
                return _silver_task("queretaro", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_queretaro_po")
            def silver_queretaro_po(ds: str = None) -> str:
                return _silver_task("queretaro", "po", ds, dedup_cols=["url_pdf", "fecha"])

            silver_queretaro_gaceta()
            silver_queretaro_po()

        with TaskGroup("guanajuato"):
            @task(task_id="silver_guanajuato_gaceta")
            def silver_guanajuato_gaceta(ds: str = None) -> str:
                return _silver_task("guanajuato", "gaceta", ds, dedup_cols=["url_detalle", "expediente"])

            @task(task_id="silver_guanajuato_po")
            def silver_guanajuato_po(ds: str = None) -> str:
                return _silver_task("guanajuato", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_guanajuato_gaceta()
            silver_guanajuato_po()

        with TaskGroup("michoacan"):
            @task(task_id="silver_michoacan_gaceta")
            def silver_michoacan_gaceta(ds: str = None) -> str:
                return _silver_task("michoacan", "gaceta", ds, dedup_cols=["url_pdf", "titulo"])

            @task(task_id="silver_michoacan_po")
            def silver_michoacan_po(ds: str = None) -> str:
                return _silver_task("michoacan", "po", ds, dedup_cols=["url_pdf", "nombre"])

            silver_michoacan_gaceta()
            silver_michoacan_po()

    # ===========================================================================
    # REGIÓN NORTE
    # ===========================================================================
    with TaskGroup("norte") as tg_norte:

        with TaskGroup("baja_california"):
            @task(task_id="silver_bc_gaceta")
            def silver_bc_gaceta(ds: str = None) -> str:
                return _silver_task("baja_california", "gaceta", ds, dedup_cols=["url_pdf", "fecha"])

            silver_bc_gaceta()

        with TaskGroup("baja_california_sur"):
            @task(task_id="silver_bcs_po")
            def silver_bcs_po(ds: str = None) -> str:
                return _silver_task("baja_california_sur", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_bcs_po()

        with TaskGroup("sonora"):
            @task(task_id="silver_sonora_gaceta")
            def silver_sonora_gaceta(ds: str = None) -> str:
                return _silver_task("sonora", "gaceta", ds, dedup_cols=["id", "fecha"])

            @task(task_id="silver_sonora_po")
            def silver_sonora_po(ds: str = None) -> str:
                return _silver_task("sonora", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_sonora_gaceta()
            silver_sonora_po()

        with TaskGroup("sinaloa"):
            @task(task_id="silver_sinaloa_gaceta")
            def silver_sinaloa_gaceta(ds: str = None) -> str:
                return _silver_task("sinaloa", "gaceta", ds, dedup_cols=["id", "fecha"])

            @task(task_id="silver_sinaloa_po")
            def silver_sinaloa_po(ds: str = None) -> str:
                return _silver_task("sinaloa", "po", ds, dedup_cols=["pdf_url", "fecha"])

            silver_sinaloa_gaceta()
            silver_sinaloa_po()

        with TaskGroup("durango"):
            @task(task_id="silver_durango_gaceta")
            def silver_durango_gaceta(ds: str = None) -> str:
                return _silver_task("durango", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_durango_po")
            def silver_durango_po(ds: str = None) -> str:
                return _silver_task("durango", "po", ds, dedup_cols=["url_pdf", "titulo"])

            silver_durango_gaceta()
            silver_durango_po()

        with TaskGroup("zacatecas"):
            @task(task_id="silver_zacatecas_gaceta")
            def silver_zacatecas_gaceta(ds: str = None) -> str:
                return _silver_task("zacatecas", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_zacatecas_po")
            def silver_zacatecas_po(ds: str = None) -> str:
                return _silver_task("zacatecas", "po", ds, dedup_cols=["url_pdf", "fecha"])

            silver_zacatecas_gaceta()
            silver_zacatecas_po()

        with TaskGroup("aguascalientes"):
            @task(task_id="silver_aguascalientes_gaceta")
            def silver_aguascalientes_gaceta(ds: str = None) -> str:
                return _silver_task("aguascalientes", "gaceta", ds, dedup_cols=["id", "numero_agenda"])

            silver_aguascalientes_gaceta()

        with TaskGroup("jalisco"):
            @task(task_id="silver_jalisco_gaceta")
            def silver_jalisco_gaceta(ds: str = None) -> str:
                return _silver_task("jalisco", "gaceta", ds, dedup_cols=["url", "punto_titulo"])

            @task(task_id="silver_jalisco_po")
            def silver_jalisco_po(ds: str = None) -> str:
                return _silver_task("jalisco", "po", ds, dedup_cols=["link_pdf", "id_newspaper"])

            silver_jalisco_gaceta()
            silver_jalisco_po()

        with TaskGroup("colima"):
            @task(task_id="silver_colima_gaceta")
            def silver_colima_gaceta(ds: str = None) -> str:
                return _silver_task("colima", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            silver_colima_gaceta()

        with TaskGroup("nayarit"):
            @task(task_id="silver_nayarit_po")
            def silver_nayarit_po(ds: str = None) -> str:
                return _silver_task("nayarit", "po", ds, dedup_cols=["url_pdf", "fecha_publicacion"])

            silver_nayarit_po()

        with TaskGroup("nuevo_leon"):
            @task(task_id="silver_nuevo_leon_gaceta")
            def silver_nuevo_leon_gaceta(ds: str = None) -> str:
                return _silver_task("nuevo_leon", "gaceta", ds, dedup_cols=["url_pdf", "expediente"])

            @task(task_id="silver_nuevo_leon_po")
            def silver_nuevo_leon_po(ds: str = None) -> str:
                return _silver_task("nuevo_leon", "po", ds, dedup_cols=["url_pdf", "numero", "parte"])

            silver_nuevo_leon_gaceta()
            silver_nuevo_leon_po()

        with TaskGroup("tamaulipas"):
            @task(task_id="silver_tamaulipas_gaceta")
            def silver_tamaulipas_gaceta(ds: str = None) -> str:
                return _silver_task("tamaulipas", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_tamaulipas_po")
            def silver_tamaulipas_po(ds: str = None) -> str:
                return _silver_task("tamaulipas", "po", ds, dedup_cols=["url_pdf", "fecha", "titulo"])

            silver_tamaulipas_gaceta()
            silver_tamaulipas_po()

        with TaskGroup("chihuahua"):
            @task(task_id="silver_chihuahua_gaceta")
            def silver_chihuahua_gaceta(ds: str = None) -> str:
                return _silver_task("chihuahua", "gaceta", ds, dedup_cols=["sesion_id", "fecha"])

            @task(task_id="silver_chihuahua_po")
            def silver_chihuahua_po(ds: str = None) -> str:
                return _silver_task("chihuahua", "po", ds, dedup_cols=["url_ejemplar", "fecha_iso"])

            silver_chihuahua_gaceta()
            silver_chihuahua_po()

        with TaskGroup("coahuila"):
            @task(task_id="silver_coahuila_gaceta")
            def silver_coahuila_gaceta(ds: str = None) -> str:
                return _silver_task("coahuila", "gaceta", ds, dedup_cols=["url_pdf", "descripcion"])

            @task(task_id="silver_coahuila_po")
            def silver_coahuila_po(ds: str = None) -> str:
                return _silver_task("coahuila", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_coahuila_gaceta()
            silver_coahuila_po()

        with TaskGroup("san_luis"):
            @task(task_id="silver_san_luis_gaceta")
            def silver_san_luis_gaceta(ds: str = None) -> str:
                return _silver_task("san_luis", "gaceta", ds, dedup_cols=["url_pdf", "nombre"])

            @task(task_id="silver_san_luis_po")
            def silver_san_luis_po(ds: str = None) -> str:
                return _silver_task("san_luis", "po", ds, dedup_cols=["id", "fecha_publicacion"])

            silver_san_luis_gaceta()
            silver_san_luis_po()

    # ===========================================================================
    # REGIÓN SUR
    # ===========================================================================
    with TaskGroup("sur") as tg_sur:

        with TaskGroup("chiapas"):
            @task(task_id="silver_chiapas_gaceta")
            def silver_chiapas_gaceta(ds: str = None) -> str:
                return _silver_task("chiapas", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_chiapas_po")
            def silver_chiapas_po(ds: str = None) -> str:
                return _silver_task("chiapas", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_chiapas_gaceta()
            silver_chiapas_po()

        with TaskGroup("veracruz"):
            @task(task_id="silver_veracruz_gaceta")
            def silver_veracruz_gaceta(ds: str = None) -> str:
                return _silver_task("veracruz", "gaceta", ds, dedup_cols=["gaceta_pdf", "fecha"])

            @task(task_id="silver_veracruz_po")
            def silver_veracruz_po(ds: str = None) -> str:
                return _silver_task("veracruz", "po", ds, dedup_cols=["url_pdf", "nombre"])

            silver_veracruz_gaceta()
            silver_veracruz_po()

        with TaskGroup("tabasco"):
            @task(task_id="silver_tabasco_gaceta")
            def silver_tabasco_gaceta(ds: str = None) -> str:
                return _silver_task("tabasco", "gaceta", ds, dedup_cols=["url_pdf", "numero"])

            @task(task_id="silver_tabasco_po")
            def silver_tabasco_po(ds: str = None) -> str:
                return _silver_task("tabasco", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_tabasco_gaceta()
            silver_tabasco_po()

        with TaskGroup("campeche"):
            @task(task_id="silver_campeche_gaceta")
            def silver_campeche_gaceta(ds: str = None) -> str:
                return _silver_task("campeche", "gaceta", ds, dedup_cols=["url_pdf", "titulo"])

            @task(task_id="silver_campeche_po")
            def silver_campeche_po(ds: str = None) -> str:
                return _silver_task("campeche", "po", ds, dedup_cols=["url_pdf", "titulo"])

            silver_campeche_gaceta()
            silver_campeche_po()

        with TaskGroup("quintana_roo"):
            @task(task_id="silver_qroo_gaceta")
            def silver_qroo_gaceta(ds: str = None) -> str:
                return _silver_task("quintana_roo", "gaceta", ds, dedup_cols=["url", "titulo"])

            @task(task_id="silver_qroo_po")
            def silver_qroo_po(ds: str = None) -> str:
                return _silver_task("quintana_roo", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_qroo_gaceta()
            silver_qroo_po()

        with TaskGroup("yucatan"):
            @task(task_id="silver_yucatan_gaceta")
            def silver_yucatan_gaceta(ds: str = None) -> str:
                return _silver_task("yucatan", "gaceta", ds, dedup_cols=["descripcion", "fecha_presentada"])

            @task(task_id="silver_yucatan_po")
            def silver_yucatan_po(ds: str = None) -> str:
                return _silver_task("yucatan", "po", ds, dedup_cols=["url_pdf", "numero"])

            silver_yucatan_gaceta()
            silver_yucatan_po()


silver_estados_dag()
