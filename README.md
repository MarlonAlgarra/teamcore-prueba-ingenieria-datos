# Prueba Técnica

## Descripción General: Ejercicio 1

Este proyecto implementa un pipeline ETL orquestado con **Apache Airflow**, encargado de:
1. Descargar un archivo CSV masivo desde **Dropbox**.
2. Validar su existencia antes de procesarlo.
3. Ejecutar un proceso **ETL optimizado** que limpia y carga los datos hacia una base de datos **PostgreSQL**.
4. Validar la carga y registrar métricas de calidad.

El objetivo es demostrar un flujo de datos reproducible, escalable y eficiente, simulando un entorno productivo de ingeniería de datos.

---

## Arquitectura del Proyecto

airflow/
├─ dags/
│ └─ etl_dag.py # DAG principal de Airflow
| └─ docker-compose.py # Archivo YAML con la información para el docker
├─ etl/
│ ├─ config.py # Configuración global del proyecto
│ ├─ download.py # Lógica para descargar datos desde Dropbox
│ ├─ run.py # Orquestador del proceso ETL
│ ├─ load.py # Inserción optimizada con COPY FROM STDIN
│ ├─ transform.py # Transformaciones y limpieza de datos
│ ├─ io.py # Lectura eficiente de CSV por chunks
│ ├─ tasks/ # Tareas modulares usadas por el DAG
│ │ ├─ download_task.py
│ │ ├─ etl_task.py
│ │ ├─ validate_task.py
│ └─ utils/
│ └─ logger.py # Configuración centralizada de logging


El flujo es completamente modular:
- El **DAG** orquesta las tareas.
- Cada tarea está definida en un módulo independiente.
- La configuración y los logs se centralizan en un único lugar.

---

## Flujo del Pipeline

1. **Descarga del archivo**  
   Se obtiene un CSV desde Dropbox utilizando una URL directa (`dl=1`).  
   La función `download_from_dropbox` maneja validaciones y errores de red.

2. **Verificación de archivo**  
   Un `PythonSensor` comprueba periódicamente la existencia del archivo antes de continuar.

3. **Ejecución del ETL**  
   - Lectura del CSV en chunks (`pandas.read_csv(chunksize=...)`).
   - Limpieza y normalización básica de los datos.
   - Inserción en PostgreSQL utilizando el comando `COPY FROM STDIN` para maximizar la velocidad de carga.
   - La tabla se **trunca automáticamente** antes de la primera inserción, garantizando idempotencia.

4. **Validación de datos**  
   Al final del pipeline, una tarea ejecuta un conteo de registros en la tabla `transactions`.  
   Si el total es inferior a un umbral definido, el DAG falla automáticamente.

---

## Principales Decisiones Técnicas

### Modularización
Se optó por una arquitectura modular para cumplir principios de **separación de responsabilidades**:
- Cada etapa (descarga, ETL, validación) está aislada en su propio módulo.
- Esto permite escalar fácilmente a nuevos DAGs sin duplicar código.

### Optimización de carga
Inicialmente se usó `pandas.to_sql`, pero se reemplazó por una carga directa con `COPY FROM STDIN` mediante `psycopg2`.  
Esto redujo el tiempo de carga de **49 minutos a 4 minutos** para un dataset de 10 millones de filas.

### Manejo de memoria
El uso de `chunksize=300_000` permite procesar archivos grandes sin agotar la memoria del contenedor, manteniendo un equilibrio entre rendimiento y estabilidad.

### Logging centralizado
Se configuró un logger global en `/opt/airflow/logs/etl_pipeline.log` que captura:
- Inicio y fin de cada etapa.
- Conteos de filas por chunk.
- Errores detallados con `traceback`.

### Idempotencia
La tabla `transactions` se trunca al inicio de cada ejecución, garantizando que cada corrida del DAG sea independiente y no genere duplicados.

---

## Retos Enfrentados

1. **Descarga desde Dropbox**  
   El enlace compartido es de una carpeta que contiene todos los archivos, al no poder generar un link individual por cada archivo, copié los archivos en una instancia propia de Dropbox. Al generar la url propia y probar devolvía una página HTML en lugar del CSV.  
   Se solucionó ajustando el parámetro `dl=1` y validando el contenido descargado.

2. **Tiempos largos en la inserción de la data**  
    Después de una primera implementación ingenua para la cantidad de datos existentes en el archivo, se investigó en formas de optmizar el proceso, usando la carga directa antes mencionada.
3. **Duplicación de datos**  
    En los primeros intentos generados, gracias a los Logs se identificó una acumulación de los datos en la tabla. Se añadió el control para vaciar la tabla antes de la ejecución.

## Pasos de Ejecución
1. **Inicializar DB**
   ```bash
        docker compose run --rm airflow-webserver airflow db migrate
2. **Crear usuario de base de datos:**
   ```bash
        docker compose run --rm airflow-webserver airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com -p admin
3. **Iniciar Servicios:**
   ```bash
        docker compose up -d

## Descripción General: Ejercicio 2

Construir una capa analítica sobre los datos cargados en la tabla transactions, permitiendo realizar análisis de comportamiento, detección de anomalías, control de calidad de datos y optimización del rendimiento mediante índices, vistas y triggers.

Este ejercicio amplía el pipeline ETL previo, agregando tareas SQL ejecutadas desde Airflow que realizan consultas agregadas, análisis de fraude y detección de picos anómalos en la actividad transaccional.

Agrega una carpeta "sql" en la carpeta raiz para alojar los queries desarrollados. y se crea en la carpeta tasks el archivo analysis_tasks.py que contiene las funciones que ejecutan los queries mencionados.

En adición al flujo ya existente se agrega:

1. **create_summary_view**  
    Crea una vista resumen diaria por estado y tipo de transacción.

2. **detect_failed_accounts**  
    Identifica cuentas con múltiples rechazos o sospechas de fraude.

3. **detect_daily_anomalies**  
    Detecta días con incrementos anómalos en el volumen transaccional.

## Decisiones de partición:

La tabla transactions contiene información transaccional de alto volumen, con una frecuencia de inserción constante y consultas analíticas orientadas por fecha.
Para garantizar un rendimiento óptimo y mantener la escalabilidad del sistema, se propuso una partición lógica por rango mensual sobre la columna timestamp.

## Descripción General: Ejercicio 3

Diseñar y desarrollar un pipeline ETL eficiente para procesar un archivo de logs comprimido (sample.log.gz) con aproximadamente 5 millones de registros JSONL, aplicando procesamiento en streaming, limpieza de datos, filtrado de errores (status_code ≥ 500), agregación horaria y exportación en formato Parquet (Snappy).

Se decidió realizar este pipeline integrandolo dentro del ecosistema existente de Airflow, manteniendo coherencia con la arquitectura modular de los ejercicios anteriores. Se trabajó como un nuevo DAG, con funciones nuevas en la carpeta ETL. Se procuró reutilziar funciones ya hechas en los ejercicios anteriores.

## Arquitectura después del desarrollo de la solución:

airflow/
│
├── dags/
│   ├── etl_dag.py               # Ejercicio 1–2 (CSV → Postgres)
│   ├── log_etl_dag.py           # Ejercicio 3 (JSONL GZIP → Parquet)
│   └── docker-compose.py # Archivo YAML con la información para el docker
│
etl/
│
├── tasks/
│   ├── ...
│   ├── download_log_task.py      # Descarga el log desde Dropbox
│   └── log_processing_task.py    # Procesa el log y genera Parquet
├── log_processor/
│   ├── process.py                # Pipeline principal en streaming
│   ├── utils.py                  # Limpieza y helpers
│   └── profiling.py              # Benchmarking de tiempo y memoria
├── config.py                     # Parámetros globales del ETL
└── utils/
│   └── logger.py                 # Logger centralizado
└── logs/
|   └── etl_pipeline.log          # Log consolidado del pipeline
└── sql/
    └── analysis_queries.sql                  
## Flujo del proceso:

download_log >> wait_for_log_file >> process_logs

## Eficiencia y rendimiento
Diseño optimizado

1. **Streaming en lotes** 
Evita desbordes de memoria.
1. **Procesamiento incremental** 
Permite continuar o reintentar sin reprocesar todo el archivo.
1. **Compresión Snappy** 
Balance ideal entre tamaño y velocidad de lectura.
1. **Agrupación horaria** 
Reduce cardinalidad y mejora consultas analíticas.

## Aclaración gitignore:

Se incluyeron en las carpetas de logs y data documentadas en la estructura en el gitignore, pues allí se encuentran los archivos que se descargan después de la ejecución de los piplines, que son bastante pesados. 
