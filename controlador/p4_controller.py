from pyspark.sql import SparkSession
from modelo.streaming_engine import StreamingEngine

class P4Controller:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.engine = StreamingEngine(spark)
        self.total_filas = 0  # Contador entero seguro en Python

    def callback_mostrar_y_guardar(self, df_microlote):
        """[Ej3] Muestra el micro-lote en consola y acumula el conteo en tiempo real."""
        print("\n--- NUEVO MICRO-LOTE RECIBIDO EN TIEMPO REAL ---")
        df_microlote.show(truncate=False)
        
        # Contamos y acumulamos MIENTRAS los bloques están vivos en memoria
        self.total_filas += df_microlote.count()

    def run_all(self):
        print("\n==================================================================")
        print("PRÁCTICA 4: SPARK STREAMING EN TIEMPO REAL Y SOCKETS")
        print("==================================================================")
        
        # 1. Configurar y escuchar socket
        self.engine.iniciar_flujo_socket(self.callback_mostrar_y_guardar)
        
        # 2. Ejecutar bucle hasta inactividad y detener de forma ordenada
        self.engine.ejecutar_bucle_control()
        
        # 3. Resumen final limpio y sin errores de memoria
        print("\n==================================================================")
        print("[Ej3] RESUMEN FINAL DE LA SESIÓN DE STREAMING")
        print(f"Número total de filas recibidas y procesadas: {self.total_filas}")
        print("==================================================================")
