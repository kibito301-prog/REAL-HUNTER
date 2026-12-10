import logging
import httpx
import config

log = logging.getLogger("notify")


class Notifier:
    def __init__(self):
        self.http = httpx.AsyncClient(timeout=10)
        self.enabled = bool(config.TELEGRAM_TOKEN and config.TELEGRAM_CHAT_ID)

    async def send(self, text: str):
        log.info(text.replace("\n", " | "))
        if not self.enabled:
            return
        try:
            r = await self.http.post(
                f"https://api.telegram.org/bot{config.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": config.TELEGRAM_CHAT_ID, "text": text,
                      "disable_web_page_preview": True},
            )
            r.raise_for_status()
        except Exception as e:
            log.error("Telegram: %s", e)
