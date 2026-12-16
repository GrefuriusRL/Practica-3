import os
import sys
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from controlador.p4_controller import P4Controller

# Garantiza la coincidencia de binarios de Python para evitar errores de worker [12]
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def main():
    builder = SparkSession.builder \
        .appName("Practica4_SparkStreaming_MVC") \
        .master("local[*]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.storage.replication", "1") # [13]

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    controller = P4Controller(spark)
    controller.run_all()

    spark.stop()

if __name__ == "__main__":
    main()