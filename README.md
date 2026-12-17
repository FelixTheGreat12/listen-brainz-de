# ListenBrainz DE — pipeline batch de escuchas musicales

Pipeline de datos **batch** de extremo a extremo sobre los dumps públicos de
[ListenBrainz](https://listenbrainz.org): descarga verificada → lago en GCS →
Parquet → BigQuery → modelos dbt → dashboard en Looker Studio, orquestado con
Kestra e infraestructura como código con Terraform.

Proyecto final del [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
de DataTalksClub.

| | |
|---|---|
| **Volumen** | 55.159.973 escuchas únicas · 1.111.152 artistas · 39.740 usuarios · 7.964 días |
| **Rango temporal** | 2002-12-02 → 2026-12-03 (UTC) |
| **Calidad** | `dbt build`: 29 nodos, `PASS=29 WARN=0 ERROR=0` |
| **Dashboard** | [Ver en Looker Studio](https://datastudio.google.com/reporting/8ddc074b-72d2-44c8-b5f9-812e9b9e77dc) |
| **Coste** | ~0,12 USD/mes de GCS; el resto, dentro de la capa gratuita |

---

## Índice

1. [Problema y preguntas de negocio](#1-problema-y-preguntas-de-negocio)
2. [Dataset y fuente](#2-dataset-y-fuente)
3. [Arquitectura](#3-arquitectura)
4. [Stack y decisiones de diseño](#4-stack-y-decisiones-de-diseño)
5. [Modelo de datos](#5-modelo-de-datos)
6. [Calidad y tests](#6-calidad-y-tests)
7. [Cómo reproducirlo](#7-cómo-reproducirlo)
8. [Resultados y hallazgos](#8-resultados-y-hallazgos)
9. [Limitaciones conocidas](#9-limitaciones-conocidas)
10. [Coste medido](#10-coste-medido)
11. [Estructura del repositorio](#11-estructura-del-repositorio)

---

## 1. Problema y preguntas de negocio

ListenBrainz es el servicio de *scrobbling* abierto de MetaBrainz: los usuarios
registran cada canción que escuchan y la organización publica esa actividad como
dumps públicos. Es una muestra real y voluntaria de consumo musical, con dos
particularidades que hacen el problema interesante desde ingeniería de datos:

- los dumps son **incrementales y solapados**: cada uno cubre una ventana de un
  día, pero incluye *backfill* (escuchas antiguas que llegan tarde), así que la
  misma escucha puede aparecer en varios ficheros;
- el formato es **JSON anidado sin esquema fijo** (`track_metadata.additional_info`),
  con campos que aparecen y desaparecen entre versiones.

El objetivo es construir un **lakehouse batch reproducible** que responda:

| # | Pregunta de negocio | Dónde se responde |
|---|---|---|
| P1 | ¿Cuántas escuchas y cuántos artistas distintos hay en total? | tarjetas del dashboard (`dashboard_totals`) |
| P2 | ¿Cómo evoluciona el volumen de escuchas en el tiempo? | serie mensual (`listens_monthly`) |
| P3 | ¿Qué artistas concentran la atención y cómo de concentrada está la distribución? | barras Top N (`top_artists`) |
| P4 | ¿A qué hora del día se escucha? | histograma horario (`listening_by_hour_label`) |
| P5 | ¿Cuánta actividad aporta el usuario más activo? ¿Es una distribución de cola larga? | análisis de concentración (sección 8) |

**Por qué importa:** las mismas técnicas (deduplicación de fuentes solapadas,
particionado por tiempo de evento, capas staging/marts, tests de calidad) son
las que se usan en cualquier plataforma de analítica con datos que llegan de
terceros y no se pueden pedir "corregidos".

---

## 2. Dataset y fuente

- **Origen:** <https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/>
- **Formato:** un `.tar.zst` por dump; dentro, ficheros `*.listens` en JSON Lines.
- **Licencia:** datos abiertos de MetaBrainz (uso libre con atribución).
- **Ventana de cada dump:** ~24 h, más todas las escuchas con retraso que hayan
  llegado en ese periodo.

Los **3 dumps procesados** para este informe (descargados el 2026-12-03):

| dump | día con cobertura completa | escuchas de ese día |
|---|---|---|
| 2820 | 2026-11-30 | 1.582.361 |
| 2824 | 2026-12-01 | 1.477.525 |
| 2826 | 2026-12-02 | 1.413.869 |

Total descargado: **2,18 GiB** comprimidos → **55.265.084 filas** en Parquet →
**55.159.973 escuchas únicas** en BigQuery.

> **Rotación del índice de origen.** ListenBrainz publica una ventana móvil de
> ~30 dumps incrementales: los antiguos desaparecen del listado. El 2026-12-16
> el índice ya no contenía 2820 (sí 2824 y 2826). La copia exacta de los tres
> ficheros originales está archivada en la zona de aterrizaje de GCS
> (`raw/listenbrainz/incremental/{2820,2824,2826}/`): para reproducir **estas**
> cifras hay que partir de esa copia. Una ejecución nueva con `MAX_DUMPS=3`
> ingiere los dumps vigentes y produce otros totales.

> El detalle de la exploración inicial está en [`docs/exploracion.md`](docs/exploracion.md)
> y el estudio de solape entre dumps en [`docs/solape.md`](docs/solape.md)
> (104.388 claves compartidas entre 2824 y 2826, backfill en el 99,9 % y el
> 100 % de los casos respectivamente).

**Campos que se conservan:**

| columna | tipo | notas |
|---|---|---|
| `user_name` | STRING | usuario de ListenBrainz |
| `timestamp` | TIMESTAMP | momento de la escucha (UTC) |
| `recording_msid` | STRING | id de la grabación |
| `track_name` | STRING | título |
| `artist_name` | STRING | artista (columna de clustering) |
| `release_name` | STRING | álbum; 5,1 % nulos |
| `duration_ms` | INTEGER | duración; 74,9 % nulos |
| `submission_client` | STRING | cliente que envió la escucha |
| `recording_mbid` | STRING | id de MusicBrainz, si existe |
| `dump_id` | STRING | linaje: dump que insertó la fila |

---

## 3. Arquitectura

```mermaid
flowchart LR
    A["ListenBrainz<br/>dumps incrementales"] -->|"HTTPS + sha256"| B["data/raw<br/>.tar.zst"]
    B -->|"upload idempotente<br/>tamaño + md5"| C["GCS<br/>zona de aterrizaje"]
    C -->|"tar.zst → Parquet"| D["GCS staging<br/>*.parquet"]
    D -->|"load job + MERGE"| E["BigQuery raw_listens<br/>particionada por día"]
    E --> F["dbt · stg_listens<br/>(vista)"]
    F --> G["dbt · 6 marts<br/>(tablas)"]
    G --> H["Looker Studio<br/>dashboard público"]
    K["Kestra<br/>docker compose"] -.->|"orquesta las 5 tareas"| B
```

**Capas:**

| capa | tecnología | contenido |
|---|---|---|
| Landing | GCS | `.tar.zst` originales, inmutables, con metadatos `dump_id` |
| Staging (lake) | GCS | un Parquet por dump, esquema tipado |
| Warehouse | BigQuery | `raw_listens` (fuente) + `stg_listens` (vista) + 6 marts |
| Transformación | dbt Core | staging + marts, 22 tests de datos |
| Orquestación | Kestra | flow de 5 tareas + schedule mensual |
| Visualización | Looker Studio | 5 gráficos sobre los marts |
| Infraestructura | Terraform | bucket, dataset, service account e IAM |

**Flujo de una ejecución:**

1. `download_dumps.py` resuelve el índice Apache del origen, descarga y **verifica
   el sha256** publicado.
2. `upload_to_gcs.py` sube al bucket y omite lo que ya está (mismo tamaño y md5).
3. `dump_to_parquet.py` descomprime en streaming (`zstd` + `tar`), parsea el JSON
   y escribe Parquet en GCS, sin pasar por disco más que el fichero final.
4. `load_to_bigquery.py` carga el Parquet en una tabla de staging y hace `MERGE`
   **año a año** contra `raw_listens`.
5. `dbt build` reconstruye la vista de staging, los 6 marts y ejecuta los 22 tests.

---

## 4. Stack y decisiones de diseño

| decisión | alternativa descartada | motivo |
|---|---|---|
| **GCP** (GCS + BigQuery) | local + Postgres/DuckDB | 1 TiB de consultas y 10 GiB de almacenamiento gratis al mes; sin servidores que mantener. |
| **GCS como landing zone inmutable** | procesar solo en local | El lago es la fuente de verdad reproducible: si un modelo falla, se reprocesa sin volver a descargar 2,18 GiB. |
| **Parquet intermedio** | cargar el JSON directamente | Columnar, tipado y ~10× más pequeño; el JSON anidado obliga a parsear en cada consulta. |
| **Particionar por `DATE(timestamp)`** | particionar por fecha de ingesta | El tiempo de **evento** es el que consulta el dashboard y hace las cargas idempotentes y reproducibles. |
| **Clusterizar por `artist_name`** | sin clustering | `top_artists` y los filtros por artista leen muchos menos bloques. |
| **`MERGE` con clave `(user_name, timestamp, recording_msid)`** | `INSERT` + `SELECT DISTINCT` | Deduplica entre dumps solapados sin borrar filas ni recargar la tabla entera; reejecutar un dump inserta 0 filas. |
| **`MERGE` en tandas anuales** | un único `MERGE` | BigQuery limita a 4.000 las particiones que puede tocar una sentencia DML y los datos abarcan 7.964 días. |
| **Staging sin particionar** | staging particionado | Un *load job* tampoco puede escribir en más de 4.000 particiones; el staging se clusteriza por `timestamp` y se recrea en cada dump. |
| **dbt** | scripts SQL a mano | El DAG se declara con `ref()`, los tests y la documentación viven con el modelo, y `dbt build` ordena la ejecución. |
| **Kestra** | Airflow, Prefect | Un solo YAML, sin scheduler ni base de datos extra más allá de Postgres, y la UI sirve para lanzar y ver logs. |
| **Looker Studio** | Tableau Public, Metabase | Conector nativo de BigQuery, gratis y enlace público sin instalar nada. |
| **3 dumps** | todos los históricos | Cubre 24 años de actividad con 2,18 GiB; el histórico completo son cientos de GiB y no aporta al objetivo del proyecto. |

**Sin rutas ni IDs en el código.** Proyecto, bucket, dataset y credenciales salen
de `.env`; Terraform usa `terraform.tfvars`. `dbt/profiles.yml` lee
`GCP_PROJECT_ID`, `BQ_DATASET`, `GOOGLE_APPLICATION_CREDENTIALS` y `GCP_LOCATION`.

**Limpieza sin destruir información.** El staging normaliza (`nullif(trim(...), '')`)
y deduplica, pero **no borra filas ni imputa nulos**: `duration_ms` ausente se
queda nulo y el análisis lo tiene en cuenta.

---

## 5. Modelo de datos

```
raw_listens (BigQuery, particionada por día, clusterizada por artista)
    └── stg_listens (vista: trim + listen_date / listen_hour / listen_dayofweek)
            ├── listens_daily            → 1 fila por día
            ├── top_artists              → 1 fila por artista
            ├── listening_by_hour        → 1 fila por hora (0-23)
            │       └── listening_by_hour_label  → hora como texto "00".."23"
            ├── listens_monthly          → 1 fila por mes
            └── dashboard_totals         → 1 fila con los totales
```

| modelo | grano | para qué |
|---|---|---|
| `stg_listens` | escucha | capa limpia y tipada |
| `listens_daily` | día | serie temporal diaria (7.964 filas) |
| `top_artists` | artista | distribución categórica (1,1 M filas) |
| `listening_by_hour` | hora | histograma de actividad |
| `listening_by_hour_label` | hora (`00`-`23`) | variante para Looker: evita que agrupe la hora numérica en rangos |
| `listens_monthly` | mes | serie mensual del dashboard (262 filas) |
| `dashboard_totals` | total | tarjetas de totales |

Los tres últimos existen porque Looker Studio necesitaba formas concretas
(horas como texto, una fila de totales, serie mensual sin los días de cobertura
completa de 2026). Antes eran vistas creadas a mano; ahora son modelos dbt con
`ref()`, así que el orden de construcción lo garantiza el DAG y no la memoria
de quien ejecuta.

---

## 6. Calidad y tests

`dbt build` ejecuta **22 tests de datos** además de construir los modelos:

- **unicidad de la clave de negocio** (`assert_unique_listen`, test singular):
  si el `MERGE` duplicase una escucha, devuelve filas y el build falla;
- **unicidad de cada dimensión** (`listen_date`, `artist_name`, `listen_hour`, `hora`, `mes`);
- **no nulos** en las columnas que sostienen el dashboard;
- **valores aceptados** para `listen_hour` (0-23).

Resultado actual:

```
Finished running 6 table models, 22 data tests, 1 view model in 34.63 seconds
Completed successfully
Done. PASS=29 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=29
```

Los tests se ejecutan **después** de cada modelo, no al final: si `top_artists`
produce un artista duplicado, los modelos que dependen de él no llegan a correr.

**Prueba de clon limpio (2026-12-16).** Desde un clon sin `.env`, `keys/`,
`data/` ni `.venv`: `pip install -r requirements.txt` → OK; `terraform validate`
→ OK; `docker compose up --build` → Kestra y Postgres arriba; `dbt debug` → OK;
flow de Kestra con `2824,2826` → `SUCCESS` en 8m55s (descarga real, subida y
Parquet omitidos por idempotencia, `MERGE` con **0 filas insertadas** en los 3
dumps y `PASS=29`).

---

## 7. Cómo reproducirlo

### Requisitos

| herramienta | versión | para qué |
|---|---|---|
| Python | 3.12 | scripts de ingesta y dbt |
| Docker Desktop | reciente | Kestra + Postgres |
| Terraform | ≥ 1.6 | bucket, dataset, service account |
| gcloud CLI | reciente | crear la clave de la service account |
| Cuenta GCP | con facturación | capa gratuita suficiente |

### 1. Clonar e instalar

```powershell
git clone https://github.com/FelixTheGreat12/listen-brainz-de.git listenbrainz-de
cd listenbrainz-de
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

En Linux/macOS: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`.

### 2. Crear la infraestructura

```powershell
cd infra
Copy-Item terraform.tfvars.example terraform.tfvars
# edita project_id con tu proyecto real
terraform init
terraform apply
cd ..
```

Crea el bucket, el dataset `listenbrainz`, la service account
`listenbrainz-pipeline` y le concede `storage.objectAdmin` sobre el bucket y
`bigquery.dataEditor` + `bigquery.jobUser` en el proyecto.

### 3. Crear la clave y el `.env`

```powershell
New-Item -ItemType Directory -Force keys
gcloud iam service-accounts keys create keys/sa.json `
  --iam-account "$(terraform -chdir=infra output -raw service_account_email)"

Copy-Item .env.example .env
```

Rellena `.env` con las salidas de Terraform:

```ini
GCP_PROJECT_ID=tu-proyecto
GCP_LOCATION=EU
GCS_BUCKET=tu-proyecto-listenbrainz-raw
BQ_DATASET=listenbrainz
GOOGLE_APPLICATION_CREDENTIALS=keys/sa.json
MAX_DUMPS=3
```

`location` de Terraform y `GCP_LOCATION` deben coincidir: bucket y dataset en la
misma región evitan pagar salida de datos.

### 4. Ejecutar el pipeline

**Opción A — orquestado con Kestra (recomendada):**

```powershell
docker compose up -d --build
```

- UI: <http://localhost:8080> → inicia sesión con `admin@kestra.io` / `Admin1234` (credenciales locales de desarrollo definidas en `docker-compose.yml`; Kestra exige basic auth desde la 0.24) → *Flows* → *Import* → `flows/listenbrainz.yml`
- *Execute* con `dump_ids` = IDs disponibles separados por comas (p. ej. `2824,2826`; vacío = los `MAX_DUMPS` más recientes del índice). Consulta cuáles siguen publicados con `python ingest\download_dumps.py --list` (ver nota de rotación en la sección 2)

El flow encadena descarga → GCS → Parquet → BigQuery → dbt y deja el log de cada
tarea en la UI. El trigger `mensual` lo lanza el día 1 de cada mes a las 06:00
(Europe/Madrid).

**Opción B — a mano:**

```powershell
python ingest\download_dumps.py --list          # IDs aún publicados
python ingest\download_dumps.py --ids 2824,2826 # usa IDs disponibles
python ingest\upload_to_gcs.py
python ingest\dump_to_parquet.py --all
python ingest\load_to_bigquery.py --all
```

Los cuatro scripts son idempotentes: relanzarlos no duplica datos ni vuelve a
subir lo que ya está.

### 5. Construir los modelos

```powershell
.\dbt\run.ps1 build --no-partial-parse
```

`run.ps1` carga `.env`, resuelve la ruta de la clave a absoluta, desactiva la
caché de dbt y ejecuta el `dbt` del venv. En Linux/macOS:

```bash
export $(grep -v '^#' .env | xargs)
export DBT_PROFILES_DIR=dbt DBT_RUN_CACHE_DISABLED=true
dbt build --no-partial-parse --project-dir dbt
```

> `--no-partial-parse` es necesario si el directorio `dbt/target` lo generó otro
> sistema operativo (por ejemplo, el contenedor de Kestra): dbt guarda rutas con
> separadores del SO de origen y el parseo parcial falla.

### 6. Dashboard

En Looker Studio: *Crear* → *Informe* → conector **BigQuery** → proyecto
`tu-proyecto` → dataset `listenbrainz`, y añade estas fuentes:

| fuente | gráfico | campos |
|---|---|---|
| `listens_monthly` | serie temporal | dimensión `mes`, métrica `listens` |
| `top_artists` | barras horizontales | dimensión `artist_name`, métrica `listens` |
| `listening_by_hour_label` | barras | dimensión `hora`, métrica `listens` |
| `dashboard_totals` | 2 tarjetas | `escuchas_totales`, `artistas_distintos` |

### 7. Verificar

```powershell
bq query --use_legacy_sql=false --location=EU --format=csv `
  'SELECT COUNT(*) AS filas FROM `TU_PROYECTO.listenbrainz.raw_listens`'
```

Valores esperados con los 3 dumps del proyecto:

| objeto | filas |
|---|---|
| `raw_listens` | 55.159.973 |
| `listens_daily` | 7.964 |
| `top_artists` | 1.111.152 |
| `listening_by_hour` / `_label` | 24 |
| `listens_monthly` | 262 |
| `dashboard_totals` | 1 |

---

## 8. Resultados y hallazgos

<!-- TODO: añadir captura en dashboards/dashboard.png y enlazarla aquí -->

### Totales

- **55.159.973** escuchas únicas de **39.740** usuarios.
- **1.111.152** artistas distintos; **7.964** días con actividad (2002-12-02 → 2026-12-03).

### Top 10 artistas

| # | artista | escuchas | usuarios | escuchas/usuario |
|---|---|---|---|---|
| 1 | BTS | 697.001 | 1.289 | **541** |
| 2 | Kanye West | 204.471 | 1.694 | 121 |
| 3 | The Beatles | 174.105 | 1.917 | 91 |
| 4 | Radiohead | 173.426 | 2.899 | 60 |
| 5 | aespa | 136.652 | 541 | **253** |
| 6 | Linkin Park | 124.740 | 3.037 | 41 |
| 7 | Taylor Swift | 112.390 | 1.898 | 59 |
| 8 | Lana Del Rey | 103.760 | 1.557 | 67 |
| 9 | Kendrick Lamar | 103.699 | 1.733 | 60 |
| 10 | The Weeknd | 99.694 | 2.005 | 50 |

### Concentración: pocos usuarios, muchos artistas

| dimensión | hallazgo |
|---|---|
| Usuarios | mediana **60** escuchas vs media **1.388**: distribución de cola larga. |
| Usuario top | 1.273.539 escuchas = **2,3 %** del total. |
| Top 10 usuarios | **12,2 %** del total; top 100 → **50,17 %**. |
| Artistas | 3.551 artistas concentran el **50 %** de las escuchas; 31.274 el **80 %**. |
| Top 10 artistas | solo **3,5 %** del total; top 100 → **11,73 %**. |

La asimetría entre ambas curvas es el hallazgo principal: el consumo está
**mucho más concentrado en usuarios que en artistas**. Un puñado de cuentas muy
activas genera la mitad del volumen, pero el gusto colectivo se reparte entre
cientos de miles de artistas.

Y dentro del top hay dos perfiles distintos: **BTS** lidera en volumen con
697.001 escuchas, pero solo 1.289 usuarios (**541 escuchas por usuario**), es
decir, intensidad de fandom. **Linkin Park** llega a 3.037 usuarios con 41
escuchas cada uno: mucha más gente, mucho menos intensa. Ordenar solo por
`listens` premia la obsesión; la columna `users` mide alcance.

### Ritmo horario (UTC)

- Pico a las **15:00 UTC** con el **5,68 %** del total.
- La franja **13-18 UTC** acumula ≈ **32,7 %** de las escuchas.
- Mínimo a las **04:00 UTC** (1.408.617 escuchas frente a 3.134.196 a las 15:00).

El patrón encaja con una base de usuarios mayoritariamente europea y americana:
la actividad sube cuando coinciden la tarde europea y la mañana americana.

### Serie temporal

- 262 meses con datos (2002-12 → 2026-10).
- **2026** acumula el **20,77 %** de las escuchas, pero **no es crecimiento**: es
  el efecto de los 3 días de cobertura completa (ver limitaciones).

---

## 9. Limitaciones conocidas

1. **Cobertura desigual de los dumps.** Cada dump está completo solo para el día
   que cubre su ventana (1,4-1,6 M escuchas); el resto de filas son *backfill* de
   unos ~500 usuarios por día. Por eso las series históricas están subestimadas y
   el salto de 2026 es un artefacto de cobertura, no una tendencia real.
2. **Corte fijo en `listens_monthly`.** El modelo excluye `listen_date >= 2026-11-01`
   para que tres días con 30× más volumen no aplasten la escala de 24 años. La
   fecha está en el SQL y depende de `MAX_DUMPS`: si se amplía la ingesta, hay que
   moverla (documentado en el propio modelo).
3. **Artistas de un solo usuario.** `EveryLunaEver` aparece con 76.970 escuchas
   pero **1 usuario**: el ranking mide volumen, no popularidad. Cualquier
   conclusión sobre "artistas más escuchados" debe mirar también la columna `users`.
4. **Nulos estructurales.** `duration_ms` falta en el 74,9 % de las filas y
   `release_name` en el 5,1 %. No se imputan: se documentan.
5. **Zona horaria.** Todo el análisis es UTC; el "pico de las 15:00" no es la hora
   local de ningún usuario concreto.
6. **Clave de deduplicación.** `(user_name, timestamp, recording_msid)` colapsaría
   dos reproducciones legítimas de la misma grabación en el mismo segundo. Es un
   caso extremadamente raro, pero es una decisión de diseño, no un dato perfecto.
7. **Marts de refresco completo.** Los 6 modelos se reconstruyen enteros en cada
   ejecución (~4,4 GiB escaneados). Con este volumen es barato y simple; a mayor
   escala tocaría modelos incrementales.
8. **Rotación del índice de origen.** ListenBrainz solo mantiene publicados los
   ~30 dumps incrementales más recientes; 2820 ya no está en el índice. Las
   cifras de este README corresponden a los dumps 2820, 2824 y 2826 descargados
   el 2026-12-03 y archivados en el lago; relanzar el pipeline hoy descarga los
   dumps vigentes y cambia los totales.

---

## 10. Coste medido

| recurso | uso real | coste |
|---|---|---|
| GCS (landing + staging) | 4,36 GiB (2,18 de `.tar.zst` + 2,17 de Parquet) | ~0,12 USD/mes |
| BigQuery almacenamiento | 8,35 GB lógicos / 2,42 GB físicos | dentro de los 10 GiB gratis → 0 |
| BigQuery consultas | ~4,4 GiB por `dbt build` | 0,44 % del 1 TiB/mes gratis |
| Kestra + Postgres | Docker local | 0 |
| Looker Studio | informe público | 0 |

Cada `dbt build` completo consume menos del 0,5 % de la cuota mensual gratuita de
consultas, así que se puede reconstruir el warehouse a diario sin salir del plan
gratuito. Los tres modelos auxiliares del dashboard añaden solo ~250 KiB porque
leen de tablas ya agregadas, no de `raw_listens`.

---

## 11. Estructura del repositorio

```
.
├── docker-compose.yml        Kestra + Postgres
├── requirements.txt          dependencias del pipeline y dbt
├── .env.example              variables de entorno (sin secretos)
├── infra/                    Terraform: bucket, dataset, SA, IAM
├── ingest/
│   ├── download_dumps.py     descarga + verificación sha256
│   ├── upload_to_gcs.py      subida idempotente al lago
│   ├── dump_to_parquet.py    tar.zst → Parquet en GCS
│   ├── load_to_bigquery.py   load job + MERGE año a año
│   ├── explore_dump.py       exploración inicial (Fase 1)
│   └── overlap.py            solape entre dumps (Fase 1)
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml          conexión BigQuery por variables de entorno
│   ├── run.ps1               lanzador para Windows
│   ├── models/staging/       stg_listens + fuente raw_listens
│   ├── models/marts/         6 marts + 22 tests
│   └── tests/                test singular de unicidad
├── flows/listenbrainz.yml    flow de Kestra (5 tareas + schedule)
├── kestra/dockerfile         imagen con Python y dbt
├── docs/                     exploración y análisis de solape
└── dashboards/               captura del dashboard (pendiente)
```

---

## Atribución

Datos de [ListenBrainz](https://listenbrainz.org), proyecto de
[MetaBrainz](https://metabrainz.org), publicados bajo licencia abierta.
Proyecto realizado como entrega final del Data Engineering Zoomcamp de
DataTalksClub.
