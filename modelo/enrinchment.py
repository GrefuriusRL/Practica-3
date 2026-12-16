from datetime import datetime
import yfinance as yf

def obtener_tipo_cambio_eurusd() -> float:
    """[Ej1] Obtiene la cotización actual EUR/USD desde Yahoo Finance."""
    try:
        ticker = yf.Ticker("EURUSD=X")
        precio = ticker.fast_info['last_price']
        return float(precio) if precio is not None else 1.0
    except Exception:
        return 1.0

def obtener_marcas_temporales() -> tuple[str, str, int]:
    """[Ej1] Genera fecha (YYYY-MM-DD), hora (HH:MM:SS) y día de la semana (0=Lunes)."""
    now = datetime.now()
    fecha = now.strftime("%Y-%m-%d")
    hora = now.strftime("%H:%M:%S")
    dia_semana = now.weekday()
    return fecha, hora, dia_semana