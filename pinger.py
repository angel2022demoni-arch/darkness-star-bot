"""
Лёгкий keep-alive пингер для Render free tier.
Бьёт /health раз в 10 минут, чтобы сервис не засыпал.
Запускается в фоне в Arena.
"""
import asyncio
import time
import urllib.request

URL = "https://darkness-star-bot.onrender.com/health"

async def main():
    while True:
        try:
            with urllib.request.urlopen(URL, timeout=30) as r:
                body = r.read().decode(errors="ignore")
                print(f"[{time.strftime('%H:%M:%S')}] ping -> {r.status} {body!r}", flush=True)
        except Exception as e:
            print(f"[{time.strftime('%H:%M:%S')}] ping error: {e}", flush=True)
        await asyncio.sleep(600)  # 10 минут

if __name__ == "__main__":
    asyncio.run(main())
