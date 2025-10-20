#!/bin/bash

echo "🚀 Iniciando procesamiento con Spark..."

# echo "🔄 Transformando datos históricos..."
/opt/spark/bin/spark-submit /app/src/tf_historicals.py /app/data/historicos /app/data/output/historicos

# echo "🔄 Transformando datos de pronósticos..."
# /opt/spark/bin/spark-submit /app/transform_dailies.py /app/data/forecast /app/data/output/forecast

echo "🔄 Ejecutando análisis de potencial energético..."
/opt/spark/bin/spark-submit /app/src/analisis_potencial.py /app/data/output/historicos/

echo "✅ Procesos completados."