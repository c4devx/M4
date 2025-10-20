import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, month, hour, avg, desc, lit, from_unixtime
)
from pyspark.sql.types import DoubleType

if len(sys.argv) != 2:
    print("Uso: spark-submit analisis_potencial.py <ruta_parquet>")
    sys.exit(1)

parquet_path = sys.argv[1]

spark = SparkSession.builder.appName("RenewableEnergyAnalysis").getOrCreate()

# Cargar datos
df = spark.read.parquet(parquet_path)

# Preparar columnas
df = df.withColumn("date", to_date(col("date")))  # fecha sin hora
df = df.withColumn("wind_speed_mps", col("wind_speed").cast(DoubleType()))
df = df.withColumn("PEE", col("wind_speed_mps") ** 3)

# PSE aproximado: temperatura * factor nubosidad
df = df.withColumn("cloudiness_factor", (1 - col("is_cloudy").cast("double") * 0.5))
df = df.withColumn("temperature_double", col("temperature").cast(DoubleType()))
df = df.withColumn("PSE", col("temperature_double") * col("cloudiness_factor"))


if "datetime" in df.columns:
    # timestamp_local ajustado con timezone (ambos en segundos)
    df = df.withColumn("hour_local", hour(col("datetime")))
else:
    # fallback si no hay dt/timezone, extraer hora desde la columna 'date'
    if "date" in df.columns:
        df = df.withColumn("hour_local", hour(col("date")))
    else:
        print("No hay columnas dt/timezone o date para obtener hora local")
        sys.exit(1)

# Carpeta base para guardar resultados
base_output_path = "/app/data/output/"

for city_name in df.select("city").distinct().rdd.flatMap(lambda x: x).collect():
    df_city = df.filter(col("city") == city_name)

        # Agregamos cálculo de promedio por hora local
    pse_hour_df = df_city.groupBy("hour_local") \
                         .agg(avg("PSE").alias("avg_PSE")) \
                         .orderBy("hour_local") \
                         .withColumn("city", lit(city_name))
    
    pee_hour_df = df_city.groupBy("hour_local") \
                         .agg(avg("PEE").alias("avg_PEE")) \
                         .orderBy("hour_local") \
                         .withColumn("city", lit(city_name))
    
    pse_hour_df.write.mode("overwrite").json(f"{base_output_path}pse_avg_by_hour_{city_name}")
    pee_hour_df.write.mode("overwrite").json(f"{base_output_path}pee_avg_by_hour_{city_name}")

    # 1. PSE promedio por mes
    pse_month_df = df_city.groupBy(month("date").alias("month")) \
                         .agg(avg("PSE").alias("avg_PSE")) \
                         .orderBy("month") \
                         .withColumn("city", lit(city_name))

    pse_month_df.write.mode("overwrite").json(f"{base_output_path}pse_avg_by_month_{city_name}")

    # 2. PEE promedio por mes
    pee_month_df = df_city.groupBy(month("date").alias("month")) \
                         .agg(avg("PEE").alias("avg_PEE")) \
                         .orderBy("month") \
                         .withColumn("city", lit(city_name))

    pee_month_df.write.mode("overwrite").json(f"{base_output_path}pee_avg_by_month_{city_name}")

    # 3. Condiciones climáticas días bajo potencial (PSE o PEE < 10 percentil)
    pse_threshold = df_city.approxQuantile("PSE", [0.1], 0.01)[0]
    pee_threshold = df_city.approxQuantile("PEE", [0.1], 0.01)[0]

    low_potential_days = df_city.filter(
        (col("PSE") <= pse_threshold) | (col("PEE") <= pee_threshold)
    ).select("date", "temperature", "humidity", "weather_main", "is_rainy", "is_cloudy", "city").distinct()

    low_potential_summary_df = low_potential_days.groupBy("weather_main", "is_rainy", "is_cloudy") \
                                                .count() \
                                                .orderBy(desc("count")) \
                                                .withColumn("city", lit(city_name))

    low_potential_summary_df.write.mode("overwrite").json(f"{base_output_path}low_potential_weather_{city_name}")

    # 4. Día de mayor y menor potencial total (PSE + PEE promedio)
    potential_by_day = df_city.groupBy("date") \
                              .agg((avg("PSE") + avg("PEE")).alias("total_potential")) \
                              .withColumn("city", lit(city_name))

    max_potential_day_df = potential_by_day.orderBy(desc("total_potential")).limit(1)
    min_potential_day_df = potential_by_day.orderBy("total_potential").limit(1)

    max_potential_day_df.write.mode("overwrite").json(f"{base_output_path}max_potential_day_{city_name}")
    min_potential_day_df.write.mode("overwrite").json(f"{base_output_path}min_potential_day_{city_name}")

print("Análisis completado. Resultados guardados en JSON con PySpark.")

spark.stop()
