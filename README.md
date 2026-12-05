# Proyecto 4 - Big Data urbano (Valencia)

## Descripción y objetivo

El objetivo de este proyecto es construir un *pipeline* completo de ingeniería de datos (**batch + streaming**) sobre datos abiertos de **tráfico, calidad del aire y meteorología** de Valencia. Los datos se cruzan con **Spark** y el proyecto termina con dos modelos predictivos: uno principal de NO2 horario y uno secundario de intensidad de tráfico.

## Arquitectura

Arquitectura de dos vías (**streaming + batch**) que funcionan en paralelo y no deben interferir entre sí.

Tecnologías usadas:
- MinIO
- Spark
- Power BI
- Kafka
- Cassandra
- Grafana
- Airflow

```mermaid
graph LR
    A[Geoportal + AEMET + CKAN] --> B[Recolector / Histórico Parquet]
    B --> C["MinIO (raw)"]
    C --> D[ETL con Spark]
    D --> E[Pipeline Kafka - Spark - Cassandra]
    E --> F[Orquestación con Airflow]
    F --> G[Power BI + Grafana]
    G --> H[Modelado de NO2 horario y modelo secundario]
    H --> I[Despliegue]
```

## Fuentes de datos

El principal problema de este proyecto es que no existe ningún histórico público de tráfico en Valencia, ni de calidad del aire horaria a partir de 2023. El Geoportal solo nos da la foto del momento, así que el histórico lo tenemos que ir construyendo nosotros: un recolector programado con cron guarda esas fotos cada cierto tiempo. Si deja de ejecutarse unas horas, esos datos se pierden.

Usamos tres orígenes de datos:

| Fuente | Origen | Capa/endpoint | Clave | Frecuencia | Histórico |
| --- | --- | --- | --- | --- | --- |
| Tráfico | Geoportal Valencia (ArcGIS MapServer) | `Trafico/MapServer/208` | No | Se actualiza cada pocos minutos; lo recogemos con cron (ver Bloque 1) | No, solo la foto actual |
| Calidad del aire | Geoportal Valencia (ArcGIS MapServer) | `MedioAmbiente/MapServer/156` | No | Se actualiza cada hora; lo recogemos cada hora con cron | No, solo la foto actual |
| Meteorología | AEMET OpenData | `prediccion/especifica/municipio/diaria/46250` | Sí (`AEMET_API_KEY`) | Diaria | No. Las capturas se solapan y las deduplicaremos en el Bloque 4 |
| Histórico de aire 2016–2022 | Portal CKAN | API `datastore_search` | — | Una sola carga | Sí |

### URLs de acceso

**Tráfico**

https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208/query?where=1=1&outFields=*&f=geojson

**Calidad del aire**

https://geoportal.valencia.es/server/rest/services/OPENDATA/MedioAmbiente/MapServer/156/query?where=1=1&outFields=*&f=geojson

**Meteorología (AEMET)**

AEMET funciona en dos pasos:
1. Hacemos una petición con la cabecera `api_key: <AEMET_API_KEY>` a https://opendata.aemet.es/opendata/api/prediccion/especifica/municipio/diaria/46250. El 46250 es el código INE de Valencia. Esta respuesta todavía no trae los datos: solo un JSON con `estado` y un campo `datos` que contiene otra URL.
2. Descargamos esa segunda URL (`peticion["datos"]`), que es la que devuelve la predicción.

La clave es personal y gratuita. Se pide en https://opendata.aemet.es/centrodedescargas/altaUsuario

### Parámetros de consulta del Geoportal

| Parámetro | Valor | Para qué sirve |
| --- | --- | --- |
| `where` | `1=1` | Es un filtro que siempre se cumple, así que devuelve todos los registros |
| `outFields` | `*` | Pide todos los campos |
| `f` | `geojson` | Formato de la respuesta. Si no lo ponemos, ArcGIS devuelve HTML o su propio JSON |

Para echar un vistazo sin descargarlo todo:
- Ver los campos y tipos de una capa: https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208?f=pjson
- Traer solo 3 registros: añadimos `&resultRecordCount=3` a la URL de consulta.

### Otras capas que recoge el recolector

Además de las espiras, recogemos dos capas más de tráfico:

| | Espiras (208) | Tramos (188) | Estado (192) |
| --- | --- | --- | --- |
| Qué es | Un sensor en un punto | Un tramo de calle | Un tramo de calle |
| Qué mide | Vehículos/hora | Intensidad leída y media | Nivel de tráfico (categoría) |
| Geometría | Punto | Línea | Línea |
| Se actualiza | Cada hora | En tiempo real | Cada 3 min |

También recogemos la meteo municipal del Geoportal (`MedioAmbiente/MapServer/157`).

### Campos de cada fuente

#### Tráfico – capa 208

Hay un registro por cada punto de medida de la ciudad (1210 en la muestra). Cada registro es el estado actual del sensor, no una serie temporal, por eso el histórico lo vamos sacando de acumular ingestas.

| Campo | Tipo | Qué significa | Cómo lo usamos |
| --- | --- | --- | --- |
| `idpm` | entero | Identificador del punto de medida (1209 distintos en 1210 registros) | `punto_medida` |
| `ih` | entero / null | Intensidad en vehículos/hora. Un `-1` indica que el sensor no tiene dato y un `null` que no hay lectura | `intensidad` |
| `fecha_actualizacion` | epoch en milisegundos | Última vez que se actualizó el sensor | `timestamp` (UTC) |
| `hora_actualizacion` | null | Siempre vacío en los datos observados | — |
| `angulo` | entero (grados) | Orientación del tramo o sentido | No lo usamos |
| `gid`, `globalid` | entero / GUID | Identificadores internos de ArcGIS | No los usamos |
| `created_*`, `last_edited_*` | texto / epoch ms | Datos de auditoría (quién y cuándo editó el registro) | No los usamos |
| `fiwareid` | texto / null | Id de FIWARE, vacío en los 1210 registros | No lo usamos |
| `longitud`, `latitud` | decimal (WGS84) | Coordenadas, que salen al aplanar `geometry` | Para mapas |

Problemas de calidad que hemos visto en la muestra del 2026-09-23:
- 183 registros con `ih = null`: los descartaremos en la zona trusted (`dropna`).
- 60 registros con `ih = -1`: no tienen dato, así que los filtraremos en el ETL (`intensidad >= 0`).
- Los valores más habituales son 0, 60, 90, 180, 210, 330…

#### Calidad del aire – capa 156

Hay una fila por estación (11 en la muestra), con la última medición de cada contaminante.

| Campo | Tipo | Qué significa | Cómo lo usamos |
| --- | --- | --- | --- |
| `nombre` | texto | Nombre de la estación (Dr. Lluch, Cabanyal, Centro, Viveros…) | `estacion` |
| `no2` | número / null | Dióxido de nitrógeno (µg/m³) | `no2` |
| `pm10` | número / null | Partículas de menos de 10 µm (µg/m³) | `pm10` |
| `pm25` | número / null | Partículas de menos de 2,5 µm (µg/m³) | De momento no |
| `so2`, `o3`, `co` | número / null | SO₂, ozono y CO. Vacíos en la muestra porque la estación no los mide | No los usamos |
| `fecha_carg` | epoch en milisegundos | Momento en el que se cargó la medición | `timestamp` (UTC) |
| `calidad_am` | texto | Calidad del aire en texto ("Buena", "Razonablemente Buena"…) | No lo usamos |
| `tipozona` | texto | Urbana o suburbana | No lo usamos |
| `tipoemisio` | texto | Principal fuente de emisión (por ejemplo, tráfico) | No lo usamos |
| `parametros` | texto | Contaminantes que mide la estación | Solo informativo |
| `mediciones` | null | Siempre vacío en los datos observados | — |
| `direccion`, `objectid`, `fiwareid` | texto / entero | Dirección, id de ArcGIS e id de FIWARE | No los usamos |
| `longitud`, `latitud` | decimal (WGS84) | Coordenadas de la estación | Para mapas |

Hay que tener en cuenta que no todas las estaciones miden PM10 y PM2.5 (Boulevar Sur y Viveros los devuelven a null), así que al agregar hay que ignorar los nulos.

#### Meteorología – AEMET

Es la predicción por días para el municipio de Valencia. Llega como una sola respuesta con estructura anidada, no como una lista plana. Trae más campos (cielo, viento, humedad…), pero solo nos quedamos con estos:

| Campo | Qué significa | Cómo lo usamos |
| --- | --- | --- |
| `dia[].fecha` | Día de la predicción (nos quedamos con los 10 primeros caracteres) | `fecha` |
| `dia[].temperatura.maxima` | Temperatura máxima (°C) | `temperatura_maxima` |
| `dia[].temperatura.minima` | Temperatura mínima (°C) | `temperatura_minima` |
| `dia[].probPrecipitacion[periodo="00-24"].value` | Probabilidad de lluvia en todo el día (%) | `probabilidad_precipitacion` |

Como cada ingesta trae varios días, cada ejecución genera varias filas.

#### Histórico de calidad del aire – CKAN

Es el histórico horario de calidad del aire, que también incluye variables meteorológicas de cada estación. Está publicado en el portal CKAN en dos recursos: 2016–2021 (unas 449.000 filas) y 2021–2022 (unas 201.000 filas). Lo descargamos una sola vez con la API `datastore_search`.

- Los dos ficheros usan formatos de fecha y hora distintos, y en algunas fechas el día y el mes están intercambiados.
- Guardamos todos los valores como texto, sin tocarlos; lo arreglaremos en el Bloque 4. Lo único que cambiamos son los nombres de las columnas (minúsculas, sin tildes ni espacios, por ejemplo `PM2.5` → `pm2_5`), para que Spark los lea sin problemas.

## Estructura del repositorio

Estas son las carpetas del repositorio:

| Carpeta | Contenido |
| --- | --- |
| dashboard/ | Vacío de momento |
| etl/ | Vacío de momento |
| ingesta/ | Script de carga única del histórico de aire |
| datalake/ | Scripts de subida a MinIO, actualización tras rsync y medida de huecos |
| recolector/ | Scripts de captura periódica de Geoportal y AEMET |
| data/raw | Datos ingestados. Parquet almacenado por fechas, histórico, salida de NiFi y ejecuciones.csv |
| logs/ | Carpeta donde estarán los logs de las ejecuciones |
| nifi/ | Exportación del flujo de NiFi |
| docs/img | Captura de evidencias |


## Entorno

### Anclar la versión de python del entorno

Usamos pyenv para que siempre use la misma versión:
`pyenv local 3.14.4`

### Crear el entorno

Usaremos un entorno aislado para no tener conflictos con los paquetes.
`python -m venv .venv`

Lo activamos con:
`source .venv/bin/activate`

Lo desactivamos escribiendo `deactivate` en la terminal.

### Requisitos del proyecto

Los requisitos están recogidos en **requirements.txt**. Se instala con:
`pip install -r requirements.txt`

### Como desplegar el entorno

Con el **.env.example** que nos descargaremos, lo copiamos al que utiliza el repositorio y cumplimentamos los datos que sean necesarios.
`cp .env.example .env`

Levantamos los contenedores en modo *detached* con:
`docker compose up -d`

Los servicios desplegados son **Apache NiFi** (por **HTTPS** en https://localhost:8443/nifi, con el usuario y la contraseña del `docker-compose.yml`) y **MinIO (Silo)** para el Data Lake (API en http://localhost:9002 y consola web en http://localhost:9003, puertos separados para no chocar con el Proyecto 1).

Para mirar que contenedores tenemos:
`docker compose ps`

Para parar el contenedor con:
>[!WARNING]
Perderemos los datos que no estén guardados en volumenes persistidos

`docker compose down`

## Como subir los datos al Data Lake

Con el contenedor de MinIO levantado (`docker compose up -d minio`), creamos el bucket la primera vez:

```bash
docker exec -it bigdata-minio-p4 sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb local/datalake'
```

Y ejecutamos desde la raíz del proyecto:

```bash
./datalake/actualizar_raw.sh    # hace rsync si hay RECOLECTOR_ORIGEN en .env y ejecuta subir_raw.py
python datalake/medir_huecos.py # lee ejecuciones.csv desde MinIO y saca los huecos por día y fuente
```

Los Parquet ya subidos a `raw` nunca se sobrescriben, solo se actualiza `_registro/ejecuciones.csv` si cambia de tamaño.

Para comprobar los datos:
- Consola web de MinIO (Silo) en http://localhost:9003
- Árbol del bucket con `docker exec -it bigdata-minio-p4 mc tree --depth 3 local/datalake`

## Bitácora de prácticas

> Cumplimentar al finalizar la práctica

### Bloque 0 - Entorno

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [capturas, enlaces]

### Bloque 1 - Ingesta batch

- **Objetivo:** construir la ingesta batch del proyecto: un recolector que guarda cada cierto tiempo una foto de cada fuente (Geoportal y AEMET) programado con cron, y la carga única del histórico de calidad del aire 2016–2022. Como ampliación, reproducir la captura de espiras con Apache NiFi y compararla con el script.
- **Pasos realizados:**
  1. Exploración y documentación de las fuentes (sección *Fuentes de datos*).
  2. Estructura del proyecto: `recolector/`, `ingesta/`, `data/raw/`, `logs/` y entorno virtual con `requests`, `pyarrow` y `python-dotenv`.
  3. Descarga de las capas del Geoportal con reintentos (errores de red, 429 y 5xx) y paginación.
  4. Guardado de cada captura en Parquet particionado por fecha, con la columna `captura_utc`, y registro de cada ejecución en `data/raw/_registro/ejecuciones.csv`.
  5. Descarga de AEMET en dos pasos con la API key en el `.env`.
  6. Un único punto de entrada (`recolector.py <fuentes>`) en el que un fallo en una fuente no impide recoger las demás. Si alguna falla, el script termina con código 1.
  7. Programación con cron con una frecuencia distinta por fuente.
  8. Carga única del histórico de aire con `ingesta/historico_aire.py`: 449.026 filas (2016–2021) y 201.480 (2021–2022), guardadas como texto en `data/raw/calidad_aire/historico/origen=.../`. No repite la descarga salvo con `--forzar`.
  9. Ampliación: flujo de Apache NiFi que reproduce la captura de espiras, y comparativa con el script.
- **Problemas encontrados y solución:** ver *Incidencias*.
- **Resultado:** el recolector se ejecuta con cron desde el 2026-11-08. Evidencia: captura de `crontab -l` y `data/raw/_registro/ejecuciones.csv`.

#### Evidencias
| Criterio | Evidencia |
| --- | --- |
| Fuentes del Geoportal y AEMET en Parquet, particionadas por fecha | ![Parquet particionado](<docs/img/parquets.png>) |
| Cada ejecución queda registrada | ![ejecuciones.csv](<docs/img/ejecuciones.png>) |
| Un fallo en una fuente no bloquea las demás | ![Fallo independiente](<docs/img/fallo.png>) |
| Cron programado | ![crontab -l](<docs/img/crontab.png>) |
| Histórico guardado sin alterar los valores | ![Histórico](<docs/img/historico.png>) |
| Flujo NiFi en ejecución | ![Flujo NiFi](<docs/img/nifi_flujo.png>) ![Provenance](<docs/img/nifi_data.png>) ![Ficheros NiFi](<docs/img/nifi_ficheros.png>) |

#### Diagrama de la ingesta

```mermaid
graph LR
    CRON[cron] --> R[recolector.py]
    G[Geoportal<br/>208, 188, 192, 156, 157] --> R
    A[AEMET 46250<br/>API key en .env] --> R
    R --> P[(data/raw/fuente/fecha=AAAA-MM-DD/*.parquet)]
    R --> E[(data/raw/_registro/ejecuciones.csv)]
    R --> L[(logs/recolector.log)]
    C[CKAN<br/>histórico aire 2016-2022] --> H[historico_aire.py<br/>carga única]
    H --> PH[(data/raw/calidad_aire/historico/)]
```

#### Programación con cron

Cada fuente tiene su propia frecuencia, según lo rápido que cambia en origen:

| Fuente | Frecuencia | Por qué |
| --- | --- | --- |
| Estado del tráfico (192) | Cada 10 min | Se actualiza cada 3 min, es la que más cambia |
| Tramos (188) | Cada 15 min | Se actualiza en tiempo real; con 4 fotos por hora podemos sacar la media horaria |
| Espiras (208) | Cada hora (min 5) | Se actualiza cada hora y `ih` ya es intensidad horaria |
| Aire (156) y meteo municipal (157) | Cada hora (min 20) | Medición horaria; el minuto 20 deja margen a que se publique |
| AEMET | Diaria (07:30) | La predicción se actualiza una o pocas veces al día y cada llamada trae 7 días |

Aunque la tabla de fuentes dice "ingesta diaria", con una foto al día tendríamos un solo dato de NO₂ por estación y día, y el modelo del Bloque 9 es horario. Por eso subimos la frecuencia de tráfico y aire.

```cron
*/10 * * * * cd /home/qweidev/IABD/BigData/bigdata-p4-urbano && .venv/bin/python recolector/recolector.py estado >> logs/recolector.log 2>&1
*/15 * * * * cd /home/qweidev/IABD/BigData/bigdata-p4-urbano && .venv/bin/python recolector/recolector.py tramos >> logs/recolector.log 2>&1
5 * * * *    cd /home/qweidev/IABD/BigData/bigdata-p4-urbano && .venv/bin/python recolector/recolector.py espiras >> logs/recolector.log 2>&1
20 * * * *   cd /home/qweidev/IABD/BigData/bigdata-p4-urbano && .venv/bin/python recolector/recolector.py aire meteo >> logs/recolector.log 2>&1
30 7 * * *   cd /home/qweidev/IABD/BigData/bigdata-p4-urbano && .venv/bin/python recolector/recolector.py aemet >> logs/recolector.log 2>&1
```

- `cd ...`: el recolector guarda en `data/raw` con ruta relativa, así que lo lanzamos desde la raíz del repo.
- `.venv/bin/python`: cron no activa el entorno virtual, así que usamos su Python directamente.
- `>> logs/recolector.log 2>&1`: guardamos la salida y los errores en el log, sin borrar lo anterior.

#### Ampliación: captura de espiras con Apache NiFi

Hemos reproducido en NiFi 1.28.1 (servicio en `docker-compose.yml`) la captura de la capa 208. El flujo está exportado en `nifi/espiras_208.json`.

```mermaid
graph LR
    A[InvokeHTTP<br/>capa 208, cada hora<br/>+ SSL Context Service] --> B[EvaluateJsonPath<br/>$.features]
    B --> C[SplitJson<br/>un flowfile por punto]
    C --> D[UpdateAttribute<br/>filename con marca de tiempo]
    D --> E[PutFile<br/>data/raw/nifi/]
```

| Procesador | Configuración clave |
| --- | --- |
| InvokeHTTP | GET a la URL de consulta de la capa 208, cada hora. Usa un StandardSSLContextService con un truststore que incluye el certificado raíz de la ACCV |
| EvaluateJsonPath | Destino `flowfile-content`, propiedad `features = $.features`: deja solo el array de puntos |
| SplitJson | `$.*`: un flowfile por punto de medida (1211 en cada ejecución) |
| UpdateAttribute | `filename = espiras_<AAAAMMDDTHHMMSSZ>_<índice>.json`. Hace falta porque PutFile nombra los ficheros con ese atributo |
| PutFile | Directorio `/opt/nifi/datos`, montado en `data/raw/nifi/` |

| Aspecto | Recolector Python | Flujo NiFi |
| --- | --- | --- |
| Tiempo de desarrollo | Más lento porque tengo que documentarme y asegurarme que le código funcione y no tenga bugs. | Algo más rápido, arrastrar nodos y configurarlos. Tuve contratiempos con los certificados de seguridad. |
| Facilidad para depurar un fallo | Traza completa del error en el log y una línea con `ok=0` en `ejecuciones.csv` | El error aparece como aviso en el procesador, y con Data Provenance se puede ver el contenido de cada flowfile. Algunos errores (como el del certificado) son poco claros |
| Visibilidad del estado en ejecución | Solo a través del log y del CSV | Muy buena: contadores, colas y estado de cada procesador en directo |
| Facilidad de versionado en Git | Muy buena: es código, los cambios se leen bien en un diff | Peor: se versiona un JSON exportado, largo y difícil de revisar, y sin las propiedades sensibles (la contraseña del truststore) |
| Recursos necesarios en el servidor | Mínimos: Python, `requests` y `pyarrow` | Altos: un contenedor con Java que ocupa más de 1 GB de memoria aunque no haga nada |

**Conclusión:** NiFi da mucha visibilidad y es cómodo para flujos visuales, pero para este proyecto nos quedamos con el recolector Python como solución principal. Pagina las capas grandes, guarda en Parquet (NiFi guarda un JSON por punto) y necesita muchos menos recursos en el servidor, que tiene que estar siempre encendido.

#### Incidencias

| Problema | Causa | Solución |
| --- | --- | --- |
| AEMET tardaba más de 30 s en responder | El servidor de AEMET es lento a veces | Timeout de 90 s y reintentos con espera |
| Los últimos días de AEMET salían sin probabilidad de lluvia | Del 5º día en adelante `probPrecipitacion` trae una sola entrada sin `periodo` | Tratamos la entrada sin `periodo` como el día completo (`00-24`) |
| `ih = -1` y `ih = null` en las espiras | El sensor no tiene dato o no hay lectura | Se guardan tal cual en raw; se filtrarán en el Bloque 4 |
| El cron solo funciona con el PC encendido | Cron corre dentro de WSL | Para producción habría que usar un servidor siempre encendido, los huecos quedan registrados en `ejecuciones.csv` |
| Las fechas del histórico tienen formatos distintos y algunas con día y mes intercambiados | Los dos recursos de CKAN se publicaron con criterios distintos | Se guardan tal cual como texto; se arreglarán en el Bloque 4 |
| No se podía entrar en NiFi con las credenciales del compose | NiFi exige contraseñas de al menos 12 caracteres; si no, la rechaza (`Password must be at least 12 characters`) | Contraseña de 12 caracteres y recrear el contenedor |
| NiFi daba "invalid http response" | NiFi en el puerto 8443 solo acepta HTTPS | Entrar por `https://localhost:8443/nifi` |
| NiFi no podía conectar con el Geoportal (`PKIX path building failed`) | El certificado del Geoportal es de la ACCV, cuya raíz (ACCVRAIZ1) no está en el almacén de confianza de la Java de NiFi, Python sí conecta porque `requests` usa `certifi` | Truststore con el certificado ACCVRAIZ1 y un StandardSSLContextService en InvokeHTTP |

### Bloque 2 - Bases de datos NoSQL

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

### Bloque 3 - Data Lake

- Objetivo: Desplegar un **MinIO (Silo)** propio para el proyecto y subir la zona **raw** de `data/raw` (capturas del recolector e histórico de aire) de forma incremental, automatizada y midiendo los huecos de recogida.
- Pasos realizados:
    1. Añadir el servicio `minio` (`pgsty/silo:latest`) al `docker-compose.yml` en los puertos `9002`/`9003` con volumen `minio-p4-data` y levantar el contenedor
    2. Configurar `mc` dentro del contenedor y crear el bucket `datalake`
    3. Añadir `MINIO_PASSWORD` al `.env`, instalar `boto3` y `pandas` y probar la conexión con `verificar_conexion.py`
    4. Crear `subir_raw.py` para subir `trafico`, `calidad_aire` (incluyendo `historico`), `meteo` y `_registro` a `raw/urbano` sin sobrescribir los Parquet ya existentes
    5. Crear `actualizar_raw.sh` para lanzar `rsync` (cuando hay servidor remoto en `RECOLECTOR_ORIGEN`) y ejecutar `subir_raw.py`
    6. Crear `medir_huecos.py` para leer `raw/urbano/_registro/ejecuciones.csv` desde MinIO y contar las capturas correctas por día y fuente
    7. Comprobar el árbol y los tamaños con `mc tree` y `mc du`
- Problemas encontrados y solución: en [Incidencias resueltas](#incidencias-resueltas)
- Resultado: Bucket `datalake` desplegado en `bigdata-minio-p4` con la zona `raw/urbano` completa (tráfico, calidad del aire, histórico 2016-2022, meteo y registro).

Consola web de MinIO:
![Web minio](docs/imagenes_bloque3/web_minio.png)

#### Árbol de zonas y subida incremental

1. Estructura en MinIO (`mc tree`) y tamaño por carpeta (`mc du`)

![Árbol de carpetas](docs/imagenes_bloque3/mc_tree.png)
![Detalle de objetos](docs/imagenes_bloque3/detalle_objetos.png)

2. Primera y segunda ejecución de `subir_raw.py` (en la segunda omite todo, `raw` no se sobrescribe)

![Primera ejecución subir_raw](docs/imagenes_bloque3/primera_ejecucion_subir_raw.png)
![Segunda ejecución subir_raw](docs/imagenes_bloque3/segunda_ejecucion_subir_raw.png)

#### Particionado (`fecha` vs `anyo`)

- Se particiona por **`fecha`** (`fecha=AAAA-MM-DD`) porque el recolector genera capturas continuas y las consultas filtran por días o rangos de fechas, usar `anyo` obligaría a leer todo el año en cada consulta.
- El histórico de aire 2016-2022 es una carga única y se separa por **`origen`** (`origen=2016_2021` y `origen=2021_2022`).
- En esta práctica no se crea la zona **`trusted`** porque los datos ya llegan en Parquet y la limpieza real (duplicados, fechas intercambiadas, `ih = -1` y compactación de ficheros pequeños) se hace con Spark en el bloque 4.

#### Huecos de la recogida

Capturas correctas (`ok = 1`) frente a las esperadas según la frecuencia real de nuestro cron: **espiras** 24/día, **tramos** 96/día (cada 15 minutos), **aire** 24/día, **meteo** 24/día, **estado** 144/día (cada 10 minutos) y **aemet** 1/día (07:30).

- Periodo analizado: **2026-11-08** a **2026-12-05** (28 días naturales)
- Días incompletos: **28 de 28** (el cron corre en WSL y solo recoge datos con el PC encendido)
- Días sin ninguna captura (5): **2026-11-11, 2026-11-13, 2026-11-22, 2026-11-30, 2026-12-01**
- Son huecos que no se pueden recuperar y habrá que tenerlos en cuenta al limpiar y agregar en el Bloque 4.

| Día | espiras (24) | tramos (96) | aire (24) | meteo (24) | estado (144) | aemet (1) |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-11-08 | 3 | 12 | 3 | 3 | 18 | 0 |
| 2026-11-09 | 15 | 60 | 15 | 15 | 90 | 1 |
| 2026-11-10 | 2 | 9 | 4 | 3 | 15 | 0 |
| 2026-11-11 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-12 | 6 | 26 | 7 | 7 | 38 | 0 |
| 2026-11-13 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-14 | 7 | 22 | 7 | 7 | 33 | 0 |
| 2026-11-15 | 1 | 7 | 2 | 2 | 10 | 0 |
| 2026-11-16 | 16 | 66 | 17 | 17 | 99 | 1 |
| 2026-11-17 | 15 | 59 | 15 | 15 | 89 | 1 |
| 2026-11-18 | 1 | 4 | 1 | 1 | 6 | 0 |
| 2026-11-19 | 7 | 28 | 7 | 7 | 42 | 0 |
| 2026-11-20 | 3 | 10 | 2 | 2 | 14 | 0 |
| 2026-11-21 | 5 | 21 | 5 | 5 | 31 | 0 |
| 2026-11-22 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-23 | 3 | 14 | 4 | 4 | 20 | 0 |
| 2026-11-24 | 15 | 60 | 15 | 15 | 90 | 1 |
| 2026-11-25 | 3 | 13 | 2 | 2 | 18 | 0 |
| 2026-11-26 | 5 | 23 | 6 | 6 | 33 | 0 |
| 2026-11-27 | 3 | 13 | 3 | 3 | 19 | 0 |
| 2026-11-28 | 6 | 24 | 6 | 6 | 36 | 0 |
| 2026-11-29 | 0 | 1 | 0 | 0 | 1 | 0 |
| 2026-11-30 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-12-01 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-12-02 | 3 | 12 | 2 | 2 | 16 | 0 |
| 2026-12-03 | 7 | 18 | 4 | 4 | 27 | 0 |
| 2026-12-04 | 3 | 12 | 3 | 3 | 18 | 0 |
| 2026-12-05 | 4 | 17 | 3 | 3 | 25 | 0 |

![Ejecución medir_huecos](docs/imagenes_bloque3/ejecucion_medir_huecos.png)

### Bloque 4 - Procesamiento con Spark

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

### Bloque 5 - Streaming con Kafka

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

<!--
### Bloque 6 - FIWARE e IoT

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]
-->

### Bloque 7 - Orquestación, calidad y gobierno

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

| Nombre | Ubicación | Descripción | Esquema | Frecuencia | Responsable | Sensibilidad |
| --- | --- | --- | --- | --- | --- | --- |
| [tabla] | [ruta / colección] | [] | [] | [] | [] | [baja / media / alta] |

### Bloque 8 - Visualización

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

### Bloque 9 - Inteligencia Artificial

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [tabla de métricas]

### Bloque 10 - Nube

- Objetivo: [ ]
- Pasos realizados: [ ]
- Problemas encontrados y solución: [ ]
- Resultado: [ ]

### Decisiones técnicas

Las 2–3 decisiones de diseño más importantes, con la alternativa descartada. Te servirán para la defensa (Bloque 11, apartado 3).

| Decisión | Alternativa descartada | Motivo |
| --- | --- | --- |
| MinIO propio para P4 en puertos `9002`/`9003` (`bigdata-minio-p4`) | Compartir el contenedor de P1 | Mantener cada proyecto aislado y poder levantar ambos a la vez sin choques de puertos |
| Filtrar en `subir_raw.py` solo `trafico`, `calidad_aire`, `meteo` y `_registro` | Subir todo `data/raw` | Evita subir al Data Lake los más de 1200 JSON de la prueba de NiFi y los JSON viejos de octubre |
| Particionar por `fecha` (y `origen` en histórico) | Particionar por `anyo` | Las consultas de tráfico y aire filtran por días o meses, con `anyo` habría que leer todo el año |

### Incidencias resueltas

| Problema | Causa | Solución |
| --- | --- | --- |
| `list_objects_v2` solo devolvía 1000 objetos | Límite por página de S3/MinIO y hay más de 1700 ficheros | Usar `s3.get_paginator("list_objects_v2")` |
|  `_registro/ejecuciones.csv` quedaba desactualizado en MinIO | Si no se sobrescribe nunca, no entran las ejecuciones nuevas | Actualizar solo ese CSV si cambia de tamaño, manteniendo inmutables todos los Parquet |
| `mc alias set` fallaba con `${MINIO_PASSWORD}` | Esa variable no existe dentro del contenedor de Silo | Usar `"$MINIO_ROOT_USER"` y `"$MINIO_ROOT_PASSWORD"` |

## Resultado final

> Capturas del dashboard y del modelo, y enlace al vídeo o a la demo si la hay.