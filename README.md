# Binance Volume Alerts (personal) – v2

Escanea todos los pares spot de Binance contra USDT y te envía una alerta **a tu Telegram personal** cuando detecta:

### Tipos de alerta

- **⚡ CALENTAMIENTO**: volumen fuerte + movimiento todavía pequeño (posible entrada temprana).
- **🚀 PUMP EN CURSO**: volumen fuerte + movimiento ya más claro.

### Filtros que aplica

1. Volumen de la vela ≥ `VOL_RATIO` veces el promedio de las últimas `WINDOW` velas.
2. Volumen mínimo en USDT (`MIN_QUOTE_VOL`).
3. Movimiento mínimo según el tipo (WARM / PUMP).
4. **Compras agresivas** ≥ `MIN_AGG_BUY` (calculado con los últimos trades).
5. **Imbalance del libro** (20 niveles) ≥ `MIN_BOOK_BUY`.
6. Spread ≤ `MAX_SPREAD`.

Solo cuando pasan todos los filtros se envía la alerta.

**No compra ni vende.** No publica nada en ningún canal. Tú decides si haces algo.

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs.

## Parámetros recomendados (ya vienen por defecto)

| Variable        | Valor por defecto | Qué hace                                      |
|-----------------|-------------------|-----------------------------------------------|
| VOL_RATIO       | 5                 | Multiplicador de volumen vs promedio          |
| MIN_QUOTE_VOL   | 80000             | Liquidez mínima de la vela                    |
| MIN_MOVE_WARM   | 0.003 (0.3%)      | Umbral para CALENTAMIENTO                     |
| MIN_MOVE_PUMP   | 0.015 (1.5%)      | Umbral para PUMP                              |
| MIN_AGG_BUY     | 0.60 (60%)        | % mínimo de compras agresivas                 |
| MIN_BOOK_BUY    | 0.55 (55%)        | % mínimo del libro en lado comprador          |
| MAX_SPREAD      | 0.004 (0.40%)     | Spread máximo permitido                       |
| COOLDOWN        | 900               | Segundos entre alertas del mismo par          |

Si recibes demasiadas alertas → sube `VOL_RATIO`, `MIN_QUOTE_VOL` o `MIN_AGG_BUY`.  
Si recibes muy pocas → baja un poco esos valores.

## Notas importantes

- Si ves errores 451 o 403 de Binance, el servidor de Railway puede estar en una región bloqueada. Prueba otra región en la configuración del servicio.
- Las alertas **no son recomendaciones de inversión**. Muchos picos de volumen son falsos o llegan tarde.
- Lleva un registro de las alertas que te llegan y mide cuántas realmente tuvieron continuación. Eso te dará una idea real del edge (si existe).
- Este proyecto no contiene lógica de trading automático.
