# Procesamiento de datos en tiempo real con Spark y Kafka

![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-Data%20cleaning-150458?logo=pandas&logoColor=white)

> Proyecto académico del curso Big Data (UNAD), desarrollado de forma individual.

## Descripción

Pipeline de streaming que simula la llegada en tiempo real de la Tasa de Cambio Representativa del Mercado (TRM) de Colombia a partir de su serie histórica. Un productor Python lee el CSV, limpia y enriquece cada registro y lo publica en un topic de Kafka; un consumidor con Spark Structured Streaming lo lee y calcula estadísticas agregadas por ventanas de 30 segundos, que muestra en consola.

## Funcionalidades

- Productor Kafka que lee el CSV histórico (con respaldo de codificación UTF-8 y Latin-1) y normaliza los nombres de columna.
- Limpieza del valor de la TRM (símbolos de moneda, separadores de miles y decimales) y conversión de fechas.
- Enriquecimiento de cada evento con la variación porcentual respecto al registro anterior, una etiqueta de tendencia (devaluación o revaluación leve o fuerte, estable) y una alerta por valores extremos.
- Envío de un evento JSON por registro con una pausa configurable (0,5 s por defecto) para simular flujo continuo.
- Consumidor Spark Structured Streaming que parsea el JSON con un esquema explícito y clasifica el valor de la TRM por rangos.
- Agregaciones por ventana de 30 segundos: total de registros, promedio, mínimo, máximo y variación promedio.
- Seguimiento de la ejecución desde la interfaz web de Spark (puerto 4040).

## Tecnologías

- Python con pandas y kafka-python
- Apache Kafka (productor y topic `trm_stream`)
- Apache Spark 3.5.3 con PySpark (Structured Streaming y conector `spark-sql-kafka-0-10_2.12`)

## Estructura del proyecto

```text
.
|-- kafka_producer.py            # Lee el CSV, limpia, enriquece y publica en Kafka
|-- spark_streaming_consumer.py  # Consume el topic y agrega por ventanas de 30 s
```

## Cómo ejecutarlo

Requisitos: Python 3, Apache Kafka y Apache Spark 3.5.x instalados, y las librerías `pandas` y `kafka-python`.

El dataset no se incluye en el repositorio. Descarga el CSV histórico de la TRM desde [datos.gov.co](https://www.datos.gov.co/Econom-a-y-Finanzas/Tasa-de-Cambio-Representativa-del-Mercado-Historic/mcec-87by/about_data) y guárdalo como `trm_historico.csv` junto a los scripts (columnas esperadas: `VIGENCIADESDE`, `VIGENCIAHASTA`, `VALOR`, `UNIDAD`).

```bash
# 1. Instalar dependencias de Python
pip install pandas kafka-python

# 2. Iniciar ZooKeeper y el servidor de Kafka (según tu instalación)

# 3. Crear el topic
kafka-topics.sh --create --topic trm_stream --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# 4. Ejecutar el productor
python3 kafka_producer.py

# 5. En otra terminal, ejecutar el consumidor de Spark
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_streaming_consumer.py
```

## Detalle del procesamiento

| Etapa | Regla |
|---|---|
| Tendencia | Variación mayor a 1 %: devaluación fuerte; mayor a 0: devaluación leve; menor a -1 %: revaluación fuerte; menor a 0: revaluación leve; igual a 0: estable |
| Alerta (productor) | TRM de 4.500 o más: alerta de TRM muy alta; 1.000 o menos: alerta histórica baja; en otro caso: normal |
| Clasificación (Spark) | 4.500 o más: muy alta; 4.000 o más: alta; 3.000 o más: media; 2.000 o más: baja; menos de 2.000: histórica |

El consumidor agrupa por ventana de tiempo, fecha, tendencia y clasificación, y escribe el resultado en consola en modo `complete`.

## Lo que aprendí

- Diseñar un flujo productor-consumidor con Kafka y conectarlo a Spark Structured Streaming.
- Limpiar datos reales con formatos inconsistentes antes de enviarlos a un flujo.
- Definir esquemas explícitos y agregaciones con ventanas de tiempo en Spark.

## Fuente de datos

Serie histórica "Tasa de Cambio Representativa del Mercado" de la Superintendencia Financiera de Colombia, publicada en el portal de datos abiertos del Gobierno de Colombia.

## Autor

**Javier Alexander García Mariño** - Desarrollador full-stack

- Portafolio: [alexandergarciajav.github.io/CVJavierGarcia](https://alexandergarciajav.github.io/CVJavierGarcia/)
- LinkedIn: [linkedin.com/in/javieralexandergarcia](https://www.linkedin.com/in/javieralexandergarcia)
- GitHub: [AlexanderGarciaJAV](https://github.com/AlexanderGarciaJAV)
- Correo: javiergarcia200418@gmail.com
