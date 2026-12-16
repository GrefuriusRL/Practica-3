from pyspark.sql import SparkSession
from pyspark.streaming import StreamingContext
from config.settings import (
    SOCKET_HOST, SOCKET_PORT, BATCH_INTERVAL_SECONDS, 
    INACTIVITY_THRESHOLD, ESQUEMA_STREAMING_JSON
)
from modelo.enrinchment import obtener_tipo_cambio_eurusd, obtener_marcas_temporales
from pyspark.sql import functions as F

class StreamingEngine:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.sc = spark.sparkContext
        self.ssc = StreamingContext(self.sc, BATCH_INTERVAL_SECONDS)
        self.estado_control = {"microlotes_vacios": 0, "detener": False}
        self.registros_acumulados = []

    def iniciar_flujo_socket(self, procesar_callback) -> None:
        """[Ej2 & Ej3] Conecta al socket, procesa cada RDD y gestiona la parada por inactividad."""
        lineas = self.ssc.socketTextStream(SOCKET_HOST, SOCKET_PORT)
        
        def wrapper_procesar(rdd):
            if rdd.isEmpty():
                self.estado_control["microlotes_vacios"] += 1
                print(f"[Streaming] Micro-lote vacío ({self.estado_control['microlotes_vacios']}/{INACTIVITY_THRESHOLD})")
                if self.estado_control["microlotes_vacios"] >= INACTIVITY_THRESHOLD:
                    self.estado_control["detener"] = True
                return

            # Reiniciar contador de inactividad
            self.estado_control["microlotes_vacios"] = 0
            
            # Convertir RDD JSON a DataFrame dentro de foreachRDD
            df_batch = self.spark.read.schema(ESQUEMA_STREAMING_JSON).json(rdd)
            
            # Enriquecer con fecha, hora y EUR/USD
            eur_usd = obtener_tipo_cambio_eurusd()
            fecha, hora, dia_sem = obtener_marcas_temporales()
            
            df_enriquecido = df_batch \
                .withColumn("Fecha", F.lit(fecha)) \
                .withColumn("Hora", F.lit(hora)) \
                .withColumn("Dia_Semana", F.lit(dia_sem)) \
                .withColumn("EUR_USD", F.lit(eur_usd))
            
            # Ejecutar el callback de negocio/vista
            procesar_callback(df_enriquecido)

        lineas.foreachRDD(wrapper_procesar)

    def ejecutar_bucle_control(self) -> None:
        """[Ej2] Bucle no bloqueante con parada ordenada (graceful stop)."""
        self.ssc.start()
        print("[Streaming] Motor iniciado. Escuchando socket...")
        
        while not self.estado_control["detener"]:
            self.ssc.awaitTerminationOrTimeout(1)
            
        print("[Streaming] Inactividad detectada. Deteniendo StreamingContext de forma ordenada...")
        self.ssc.stop(stopSparkContext=False, stopGraceFully=True)
        print("[Streaming] Contexto detenido correctamente.")