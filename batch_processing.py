from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, desc
from pyspark.sql.types import StructType, StructField, StringType, FloatType
import random
from datetime import datetime, timedelta

spark = SparkSession.builder \
    .appName("CalidadAire_Batch") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

random.seed(42)
departamentos = {
    "Cundinamarca": ["Bogota", "Soacha"],
    "Antioquia": ["Medellin", "Bello"],
    "Valle": ["Cali", "Palmira"],
}

registros = []
fecha_base = datetime(2024, 1, 1)
for i in range(500):
    fecha = fecha_base + timedelta(days=random.randint(0, 364))
    depto = random.choice(list(departamentos.keys()))
    municipio = random.choice(departamentos[depto])
    factor = 1.5 if municipio in ["Bogota", "Medellin", "Cali"] else 1.0
    registros.append((
        fecha.strftime("%Y-%m-%d"), depto, municipio,
        round(random.uniform(5, 80) * factor, 2),
        round(random.uniform(10, 150) * factor, 2),
        round(random.uniform(12, 28), 2),
        round(random.uniform(40, 90), 2),
    ))

schema = StructType([
    StructField("fecha", StringType()),
    StructField("departamento", StringType()),
    StructField("municipio", StringType()),
    StructField("PM25", FloatType()),
    StructField("PM10", FloatType()),
    StructField("temperatura", FloatType()),
    StructField("humedad", FloatType()),
])

df = spark.createDataFrame(registros, schema=schema)
print("Total registros: " + str(df.count()))

df = df.dropna()
df = df.filter((col("PM25") >= 0) & (col("PM25") <= 500))
df = df.withColumn("calidad",
    when(col("PM25") <= 12, "Buena")
    .when(col("PM25") <= 35, "Moderada")
    .otherwise("Danina")
)

print("\n--- Primeros registros ---")
df.show(5)

rdd = df.rdd
rdd_pm25 = rdd.map(lambda r: (r.municipio, r.PM25))
print("\n--- map: pares municipio-PM25 ---")
print(rdd_pm25.take(3))

rdd_alto = rdd_pm25.filter(lambda x: x[1] > 50)
print("\n--- filter: registros PM25 mayor a 50: " + str(rdd_alto.count()) + " ---")

rdd_suma = rdd_pm25.reduceByKey(lambda a, b: a + b)
print("\n--- reduceByKey: suma PM25 por municipio ---")
for m, s in sorted(rdd_suma.collect(), key=lambda x: -x[1]):
    print("  " + m + ": " + str(round(s, 2)))

print("\n--- Promedio PM25 por departamento ---")
df.groupBy("departamento") \
  .agg(avg("PM25").alias("PM25_prom"), count("*").alias("registros")) \
  .orderBy(desc("PM25_prom")) \
  .show()

print("\n--- Distribucion calidad del aire ---")
df.groupBy("calidad").count().orderBy(desc("count")).show()

print("\n--- Top 5 municipios mas contaminados ---")
df.groupBy("municipio") \
  .agg(avg("PM25").alias("PM25_prom")) \
  .orderBy(desc("PM25_prom")) \
  .limit(5).show()

spark.stop()
print("Procesamiento batch completado.")


        round(random.uniform(12, 28), 2),
