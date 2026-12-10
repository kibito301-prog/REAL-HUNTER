# REAL-HUNTER — señal Binance Futures → ejecución BingX Perpetuos

El bot vigila en Binance Futures (WebSocket, vela 1m) los pares con pico de volumen comprador y ejecuta en BingX
con riesgo fijo por trade, SL obligatorio en el exchange, TP, breakeven y trailing.

## Despliegue (Railway)
1. Sube todos los archivos al repo. **`.gitignore` debe llamarse exactamente `.gitignore`** (no `_gitignore`) para que `.env` nunca se suba.
2. Railway -> Variables: copia las de `.env.example` (sin comentarios). Región del servicio: Europa/Asia (Binance bloquea EE.UU.).
3. Volume montado en `/data` y `STATE_FILE=/data/state.json` (así el límite de pérdida diaria y las pausas sobreviven a redeploys).
4. Arranque: `Procfile` -> `worker: python bot.py`.

## Antes de usar dinero real
1. API de BingX: permisos **solo Futuros/Trade**, **sin retiros**. Mejor una cuenta/subcuenta dedicada al bot.
2. Deja `LIVE_TRADING=NO` con las claves puestas y espera varias señales: Telegram mostrará
   `📝 [SIMULACIÓN] ... ✅ orden de prueba válida` (BingX valida cantidad/precisión sin ejecutar nada).
3. Comprueba en el mensaje de inicio: modo HEDGE/ONE-WAY correcto, equity correcto.
4. Cambia a `LIVE_TRADING=YES`. Empieza con `RISK_PCT` bajo (0.5–1) las primeras jornadas.

## Protecciones
- SL en el exchange (STOP_MARKET, precio de marca). Si no se puede colocar tras 3 intentos, cierra la posición.
- SL por software como red de seguridad; recoloca el SL si desaparece; time-stop; cierre robusto con verificación.
- Límite de pérdida diaria (persistente), pausa tras pérdidas consecutivas, máx. posiciones, margen aislado.
- Filtros de spread, slippage, divergencia de precio Binance/BingX y antigüedad de la señal.
- Al apagarse/redeployar avisa por Telegram; las posiciones siguen protegidas por su SL/TP en BingX y se adoptan al arrancar.

## Aviso
Ningún código garantiza beneficios. Puedes perder todo el capital operado. Revisa los parámetros y no arriesgues dinero que no puedas perder.
