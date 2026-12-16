from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from config.settings import BRONZE_STREAMING_PATH, SILVER_STREAMING_PATH, GOLD_FACT_PATH

class DataLakeIntegration:
    """[Ej5 Opcional] Limpieza e integración en la arquitectura Medallón [1, 6]."""
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def guardar_en_bronze(self, df_raw: DataFrame):
        """Bronze: Guarda la copia cruda del flujo sin filtrar [6]."""
        df_raw.write.format("delta").mode("append").save(BRONZE_STREAMING_PATH)
        print(f"[Ej5 - Bronze] Registros crudos en {BRONZE_STREAMING_PATH}")

    def limpiar_y_guardar_en_silver(self, df_raw: DataFrame) -> DataFrame:
        """Silver: Elimina nulos e inconsistencias como low > high o precios <= 0 [1, 6]."""
        df_clean = df_raw \
            .dropna(subset=["ticker", "price", "high", "low", "volume"]) \
            .filter((F.col("price") > 0) & (F.col("low") <= F.col("high"))) \
            .withColumnRenamed("ticker", "Ticker") \
            .withColumnRenamed("price", "Close")

        df_clean.write.format("delta").mode("append").save(SILVER_STREAMING_PATH)
        print(f"[Ej5 - Silver] Registros limpios en {SILVER_STREAMING_PATH}")
        return df_clean

    def consolidar_en_gold(self, df_silver: DataFrame):
        """Gold: Integra en la tabla de hechos general lista para consumo analítico [11]."""
        try:
            df_silver.write.format("delta").mode("append").option("mergeSchema", "true").save(GOLD_FACT_PATH)
            print(f"[Ej5 - Gold] Cotizaciones consolidadas en {GOLD_FACT_PATH}")
        except Exception as e:
            print(f"[Ej5 - Gold] Error de integración: {e}")