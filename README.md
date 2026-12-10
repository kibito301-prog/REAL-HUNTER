# BingX Futures Trading Base (100 USDT)

Base técnica para operar **Futuros USDT-M** en BingX de forma automática.

### Configuración actual
- Capital de referencia: **100 USDT**
- Riesgo por trade: **10 USDT fijos**
- Apalancamiento: **3x**
- Stop Loss inicial: **1.2%**
- Trailing Stop: se activa al **+1.0%** y sigue a **0.6%** de distancia
- Máximo 2 posiciones abiertas
- Límite pérdida diaria: **25 USDT**
- **Modo PAPER por defecto** (simulación)

---

## ⚠️ Advertencias importantes

1. **10 USDT de riesgo por trade sobre 100 USDT es muy agresivo** (10% del capital).
2. El modo `REAL_TRADING = False` está activado por defecto. Cámbialo solo cuando entiendas el riesgo.
3. Nunca pongas permisos de **retiro** en la API de BingX.
4. Usa IP whitelist si es posible.
5. Este código es una **base técnica**. No es un sistema garantizado de beneficios.

---

## Cómo usar

### 1. Instalar dependencias
```bash
pip install -r requirements.txt
```

### 2. Configurar
Edita `config.py`:
- Pon tu `API_KEY` y `API_SECRET`
- Deja `REAL_TRADING = False` hasta que quieras pasar a real

### 3. Probar en Paper
```bash
python trader.py
```

### 4. Conectar con tu bot de volumen
Desde tu escáner de Binance, cuando se genere una señal válida:

```python
from trader import Trader

trader = Trader()

# Ejemplo
trader.on_signal("NMR-USDT", "LONG", precio_actual)

# En un loop o cada X segundos:
trader.manage_open_positions({
    "NMR-USDT": precio_actual,
    "BTC-USDT": precio_btc,
    ...
})
```

### 5. Activar dinero real
Solo cuando hayas probado bien en Paper:

1. Edita `config.py` → `REAL_TRADING = True`
2. Asegúrate de que la API tiene permisos de **Futuros** y **NO de retiro**
3. Empieza con apalancamiento bajo

---

## Estructura de archivos

```
bingx_futures_bot/
├── config.py           # Toda la configuración de riesgo
├── bingx_client.py     # Cliente API BingX Futures
├── risk_manager.py     # Lógica de tamaño, SL y trailing
├── trader.py           # Motor principal (entrada + salida)
├── requirements.txt
└── README.md
```

---

## Próximos pasos recomendados

1. Probar exhaustivamente en modo Paper.
2. Añadir notificaciones a Telegram cuando abra/cierre.
3. Registrar todos los trades en un CSV/Excel.
4. Solo después de ver resultados reales en simulación → pasar a real con tamaño aún más pequeño si es necesario.
