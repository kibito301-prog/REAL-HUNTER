# Binance Volume Alerts (personal)

Escanea todos los pares spot de Binance contra USDT y te envía una alerta **a tu Telegram personal** cuando una vela cerrada combina:

- volumen mayor o igual a `VOL_RATIO` veces el promedio de las últimas `WINDOW` velas,
- una subida mínima de `MIN_MOVE` en la vela,
- un volumen mínimo en USDT de `MIN_QUOTE_VOL` (filtra pares muy ilíquidos).

Por defecto solo avisa (`TRADE_MODE=off`). Opcionalmente puede abrir y cerrar operaciones en BingX (ver sección *Operar en BingX*).

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs.

## Notas

- Si ves errores 451 o 403 de Binance, el servidor de Railway puede estar en una región bloqueada. Prueba otra región en la configuración del servicio.
- Con muchos pares, el volumen de alertas puede ser alto. Sube `VOL_RATIO`, `MIN_QUOTE_VOL` o `COOLDOWN` si recibes demasiadas.
- Las alertas no son recomendaciones de inversión. Muchos picos de volumen son falsos o llegan tarde. Revisa cuántas alertas habrían sido útiles antes de confiar en ellas.

## Operar en BingX (futuros perpetuos, solo largos)

Cómo funciona: Binance sigue siendo la fuente de la señal. Cuando salta una alerta de un nivel incluido en `TRADE_TIERS`, el bot busca el mismo par como perpetuo en BingX (`PEPEUSDT` → `PEPE-USDT`; si no existe, lo ignora) y envía **una sola orden de mercado con stop-loss y take-profit adjuntos**. El SL/TP vive en el servidor de BingX, así que protege la posición aunque el bot se caiga. Si ni uno ni otro saltan, el bot cierra a mercado a los `TIME_STOP_SECS`.

Protecciones: margen aislado, apalancamiento fijo, máximo de posiciones simultáneas, pausa por pérdida diaria, y no entra si el precio de BingX ya se ha alejado más de `MAX_ENTRY_DEV` del de la señal.

**Orden recomendado (no te saltes pasos):**

1. `TRADE_MODE=test` con tus claves: valida firma y parámetros en `/trade/order/test` sin ejecutar nada. Mira en los logs la línea `ENTRADA ...` con los milisegundos señal→orden.
2. `TRADE_MODE=live` + `BINGX_BASE=https://open-api-vst.bingx.com`: cuenta demo de BingX (dinero simulado). Déjalo varios días y revisa los logs `RESULTADO` y las operaciones.
3. Solo entonces, `BINGX_BASE=https://open-api.bingx.com` con un `MARGIN_USDT` mínimo que puedas perder entero.

Crea la clave API con permisos de **Lectura y Trading, sin Retiros**. Las alertas de pérdida y errores te llegan por Telegram; si ves `NO pude cerrar`, cierra a mano en la app de BingX.
