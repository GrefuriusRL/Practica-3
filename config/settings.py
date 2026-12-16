from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# Parámetros del simulador por socket
SOCKET_HOST = "localhost"
SOCKET_PORT = 8080
BATCH_INTERVAL_SECONDS = 2  # Tamaño del micro-lote
INACTIVITY_THRESHOLD = 5    # Umbral de micro-lotes vacíos antes de parar

# Esquema explícito para parsear los objetos JSON recibidos
ESQUEMA_STREAMING_JSON = StructType([
    StructField("ticker", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("volume", LongType(), True)
])