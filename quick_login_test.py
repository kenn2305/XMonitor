import asyncio
import json
import os
import aiohttp

AUTH_TOKEN  = os.getenv("X_AUTH_TOKEN", "")
CT0         = os.getenv("X_CT0", "")

# Bearer token chính xác (không split)
BEARER = "AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs%3Df4LHohefWn3QEitc3uuDEIo52CaEfMSs4X9OqCDMEDFHoMbDy6"

HEADERS = {
    "authorization":             f"Bearer {BEARER}",
    "x-csrf-token":              CT0,
    "cookie":                    f"auth_token={AUTH_TOKEN}; ct0={CT0}",
    "x-twitter-active-user":    "yes",
    "x-twitter-client-language": "en",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/125.0.0.0 Safari/537.36"
    ),
}

async def test():
    async with aiohttp.ClientSession(headers=HEADERS) as session:

        # Test 1: v1.1 REST API (đơn giản hơn GraphQL)
        url = "https://twitter.com/i/api/1.1/users/show.json"
        params = {"screen_name": "kenn230305"}
        print(f"GET {url}")
        async with session.get(url, params=params) as r:
            body = await r.text()
            print(f"Status: {r.status}")
            if r.status == 200:
                data = json.loads(body)
                print(f"OK! name={data['name']} id={data['id_str']} followers={data['followers_count']}")
            else:
                print(f"Body: {body[:300]}")

asyncio.run(test())
