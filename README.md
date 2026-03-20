# pipeline-legismex-aws

Pipeline de datos legislativos mexicanos orquestado con Apache Airflow y almacenado en AWS S3, siguiendo arquitectura medallón (Bronze → Silver → Gold).

## Arquitectura general

```mermaid
flowchart TD
    subgraph Fuentes["Fuentes externas"]
        DOF["Diario Oficial\nde la Federación"]
        DIP["Gaceta\nDiputados"]
        SEN["Gaceta\nSenado"]
        EST["Congresos\nestatales\n(31 estados)"]
    end

    subgraph Bronze["Bronze — raw/legismex/"]
        B1["nacional/dof/{ds}.ndjson"]
        B2["nacional/diputados/{ds}.ndjson"]
        B3["nacional/senado/{ds}.ndjson"]
        B4["estados/{estado}/{entity}/{ds}.ndjson"]
    end

    subgraph Silver["Silver — silver/legismex/"]
        S1["nacional/{fuente}/{entity}/{ds}.parquet"]
        S2["estados/{estado}/{entity}/{ds}.parquet"]
    end

    subgraph Gold["Gold — gold/legismex/"]
        G1["gacetas/{ds}.parquet"]
        G2["po/{ds}.parquet"]
    end

    DOF --> B1
    DIP --> B2
    SEN --> B3
    EST --> B4

    B1 --> S1
    B2 --> S1
    B3 --> S1
    B4 --> S2

    S1 --> G1
    S1 --> G2
    S2 --> G1
    S2 --> G2
```

## DAGs

| DAG | Descripción | Schedule | Capa |
|-----|-------------|----------|------|
| `legismex_gaceta_diputados` | Extrae periodos, votaciones, iniciativas y dictámenes de la Cámara de Diputados | `0 8 * * *` | Bronze |
| `legismex_senado` | Extrae ediciones de la Gaceta del Senado | `0 9 * * *` | Bronze |
| `legismex_dof` | Extrae publicaciones del Diario Oficial de la Federación | `0 10 * * *` | Bronze |
| `legismex_estados_norte` | Extrae gacetas y periódicos oficiales de 15 estados del norte/occidente | `0 7 * * 1` | Bronze |
| `legismex_estados_centro` | Extrae gacetas y periódicos oficiales de 10 estados del centro | `0 7 * * 1` | Bronze |
| `legismex_estados_sur` | Extrae gacetas y periódicos oficiales de 6 estados del sureste | `0 7 * * 1` | Bronze |
| `legismex_silver_national` | Normaliza y deduplica fuentes federales | `0 12 * * *` | Silver |
| `legismex_silver_estados` | Normaliza y deduplica fuentes estatales (3 grupos regionales) | `0 10 * * 1` | Silver |
| `legismex_gold` | Genera tablas canónicas unificadas (`gacetas` y `po`) | `0 14 * * *` | Gold |

## Flujo de datos por capa

### Bronze
- Formato: NDJSON (una línea por registro)
- Ruta: `raw/legismex/{fuente}/{entidad}/{YYYY-MM-DD}.ndjson`
- Sin transformaciones; dato crudo tal como viene de la fuente

### Silver
- Formato: Parquet (pyarrow)
- Ruta estados: `silver/{prefix}/estados/{estado}/{entidad}/{ds}.parquet`
- Ruta federal: `silver/{prefix}/nacional/{fuente}/{entidad}/{ds}.parquet`
- Transformaciones aplicadas por `utils/silver.py`:
  - Normalización de strings (strip, reemplazo de vacíos/None)
  - Parseo de columnas de fecha a `datetime64`
  - Relleno de nulos configurables
  - Adición de columnas de metadata (`_estado`, `_fuente`, `_fecha_extraccion`)
  - Deduplicación por columnas clave

### Gold
- Formato: Parquet (pyarrow)
- Ruta: `gold/{prefix}/{tabla}/{ds}.parquet`
- Esquema canónico unificado:

| Columna | Descripción |
|---------|-------------|
| `_estado` | Estado o `"federal"` |
| `_fuente` | Nombre de la fuente |
| `_fecha_extraccion` | Fecha de extracción |
| `titulo` | Título o descripción del documento |
| `fecha` | Fecha del documento |
| `url_pdf` | URL del PDF |
| `numero` | Número de edición o identificador |

## Estructura del repositorio

```
pipeline-legismex-aws/
├── dags/
│   ├── utils/
│   │   ├── silver.py          # Utilidades capa Silver
│   │   └── gold.py            # Utilidades capa Gold
│   ├── legismex_national.py   # Bronze: fuentes federales
│   ├── legismex_estados_norte.py
│   ├── legismex_estados_centro.py
│   ├── legismex_estados_sur.py
│   ├── legismex_silver_national.py
│   ├── legismex_silver_estados.py
│   └── legismex_gold.py
├── tests/
│   ├── test_silver.py         # Tests unitarios utils/silver.py
│   └── test_gold.py           # Tests unitarios utils/gold.py
├── terraform/                 # Infraestructura AWS (S3, IAM)
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
└── .env.example
```

## Cobertura estatal

| Región | Estados |
|--------|---------|
| **Norte/Occidente** | Baja California, BCS, Sonora, Sinaloa, Durango, Zacatecas, Aguascalientes, Jalisco, Colima, Nayarit, Nuevo León, Tamaulipas, Chihuahua, Coahuila, San Luis Potosí |
| **Centro** | Estado de México, Morelos, Puebla, Tlaxcala, Hidalgo, Guerrero, Oaxaca, Querétaro, Guanajuato, Michoacán |
| **Sureste** | Chiapas, Veracruz, Tabasco, Campeche, Quintana Roo, Yucatán |
| **Federal** | DOF, Cámara de Diputados, Senado |

## Instalación y ejecución local

### Requisitos
- Docker y Docker Compose
- Cuenta AWS con acceso a S3

### Configuración

```bash
# 1. Copiar y completar el archivo de variables
cp .env.example .env

# 2. Generar claves requeridas por Airflow
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# → pegar en AIRFLOW_FERNET_KEY

python3 -c "import secrets; print(secrets.token_hex(32))"
# → pegar en AIRFLOW_SECRET_KEY
```

Editar `.env` con las credenciales AWS y el nombre del bucket S3.

### Levantar el entorno

```bash
# Inicializar base de datos de Airflow
docker compose up airflow-init

# Levantar todos los servicios
docker compose up -d
```

Acceder a `http://localhost:8080` (usuario: `admin`, contraseña: `admin`).

## Tests

```bash
pip install pytest pandas pyarrow boto3 botocore
pytest tests/ -v
```

Los tests no requieren conexión a AWS; todas las llamadas a S3 están mockeadas con `unittest.mock`.
