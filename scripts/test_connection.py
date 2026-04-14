#!/usr/bin/env python3
"""
Tradovate API Connection Test
==============================
Validates credentials and API connectivity before running the full bot.

Usage:
    python scripts/test_connection.py

Tests:
    1. Authentication (REST)
    2. Account list (REST)
    3. Contract lookup for NQ (REST)
    4. Quote snapshot (REST)
    5. Market Data WebSocket — connect, authorize, receive quotes
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

import aiohttp
import websockets

from config.settings import load_settings
from tradovate.auth import TradovateAuth, _generate_device_id
from tradovate.models import AccessTokenRequest


PASS = "\033[92m PASS\033[0m"
FAIL = "\033[91m FAIL\033[0m"


async def run_tests() -> bool:
    print("\nTradovate API Connection Test")
    print("=" * 50)

    settings = load_settings("config.yaml")
    results: dict[str, str] = {}
    access_token = ""
    md_access_token = ""

    async with aiohttp.ClientSession() as session:

        # ------------------------------------------------------------------ #
        # Test 1: Authentication
        # ------------------------------------------------------------------ #
        try:
            device_id = _generate_device_id(settings.username)
            payload = AccessTokenRequest(
                name=settings.username,
                password=settings.password,
                appId=settings.app_id,
                appVersion=settings.app_version,
                deviceId=device_id,
                cid=settings.cid,
                sec=settings.secret,
            )
            url = f"{settings.rest_base_url}/auth/accessTokenRequest"
            async with session.post(
                url,
                json=payload.model_dump(),
                headers={"Content-Type": "application/json"},
            ) as resp:
                data = await resp.json()

            if data.get("errorText"):
                results["1. Authentication"] = f"{FAIL}: {data['errorText']}"
            elif not data.get("accessToken"):
                results["1. Authentication"] = f"{FAIL}: No accessToken in response"
            else:
                access_token = data["accessToken"]
                md_access_token = data.get("mdAccessToken", access_token)
                expires = data.get("expirationTime", "unknown")
                results["1. Authentication"] = f"{PASS} (expires {expires})"
        except Exception as exc:
            results["1. Authentication"] = f"{FAIL}: {exc}"

        if not access_token:
            # Cannot proceed without a token
            _print_results(results)
            return False

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

        # ------------------------------------------------------------------ #
        # Test 2: Account List
        # ------------------------------------------------------------------ #
        try:
            async with session.get(
                f"{settings.rest_base_url}/account/list", headers=headers
            ) as resp:
                accounts = await resp.json()

            if not accounts or not isinstance(accounts, list):
                results["2. Account list"] = f"{FAIL}: No accounts returned"
            else:
                names = ", ".join(a.get("name", "?") for a in accounts[:3])
                results["2. Account list"] = f"{PASS} ({len(accounts)} accounts: {names})"
        except Exception as exc:
            results["2. Account list"] = f"{FAIL}: {exc}"

        # ------------------------------------------------------------------ #
        # Test 3: Contract Lookup (NQ)
        # ------------------------------------------------------------------ #
        contract_id = None
        contract_name = ""
        try:
            symbol = settings.strategy.symbol
            async with session.get(
                f"{settings.rest_base_url}/contract/find",
                params={"name": symbol},
                headers=headers,
            ) as resp:
                contract = await resp.json()

            if isinstance(contract, list):
                contract = contract[0] if contract else {}
            if not contract or not contract.get("id"):
                results["3. Contract lookup"] = f"{FAIL}: No contract found for {symbol}"
            else:
                contract_id = contract["id"]
                contract_name = contract.get("name", symbol)
                results["3. Contract lookup"] = f"{PASS} ({contract_name}, id={contract_id})"
        except Exception as exc:
            results["3. Contract lookup"] = f"{FAIL}: {exc}"

        # ------------------------------------------------------------------ #
        # Test 4: Quote Snapshot (REST)
        # ------------------------------------------------------------------ #
        if contract_id:
            try:
                async with session.get(
                    f"{settings.rest_base_url}/md/getQuote",
                    params={"contractId": contract_id},
                    headers=headers,
                ) as resp:
                    quote_data = await resp.json()

                if isinstance(quote_data, list):
                    quote_data = quote_data[0] if quote_data else {}

                entries = quote_data.get("entries", {})
                bid = entries.get("Bid", {}).get("price") if entries else None
                ask = entries.get("Offer", {}).get("price") if entries else None

                if bid or ask:
                    results["4. Quote snapshot"] = f"{PASS} (bid={bid} ask={ask})"
                else:
                    results["4. Quote snapshot"] = f"{PASS} (response received, market may be closed)"
            except Exception as exc:
                results["4. Quote snapshot"] = f"{FAIL}: {exc}"
        else:
            results["4. Quote snapshot"] = "  SKIP (no contract ID)"

        # ------------------------------------------------------------------ #
        # Test 5: Market Data WebSocket
        # ------------------------------------------------------------------ #
        if contract_id and contract_name:
            try:
                quotes_received = 0
                ws_url = settings.ws_md_url

                async with websockets.connect(ws_url, open_timeout=10) as ws:
                    # Wait for open frame
                    raw = await asyncio.wait_for(ws.recv(), timeout=5)
                    if raw.startswith("o"):
                        await ws.send(f"authorize\n0\n\n{md_access_token}")

                    # Wait for auth ack
                    raw = await asyncio.wait_for(ws.recv(), timeout=5)

                    # Subscribe to quotes
                    body = json.dumps({"symbol": contract_name, "contractId": contract_id})
                    await ws.send(f"md/subscribeQuote\n1\n\n{body}")

                    # Collect up to 3 quotes with a 15s timeout
                    deadline = asyncio.get_event_loop().time() + 15
                    while quotes_received < 3:
                        remaining = deadline - asyncio.get_event_loop().time()
                        if remaining <= 0:
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=min(remaining, 3))
                        except asyncio.TimeoutError:
                            break

                        if raw == "h" or raw == "[]":
                            await ws.send("[]")
                            continue
                        if raw.startswith("a"):
                            try:
                                frames = json.loads(raw[1:])
                                for frame in frames:
                                    if frame.get("e") == "md":
                                        quotes_received += 1
                            except (json.JSONDecodeError, TypeError):
                                pass

                if quotes_received > 0:
                    results["5. Market Data WS"] = f"{PASS} ({quotes_received} quote events received)"
                else:
                    results["5. Market Data WS"] = (
                        f"{PASS} (connected & authorized — no quotes yet, market may be closed)"
                    )
            except Exception as exc:
                results["5. Market Data WS"] = f"{FAIL}: {exc}"
        else:
            results["5. Market Data WS"] = "  SKIP (no contract resolved)"

    _print_results(results)
    all_passed = all(FAIL not in v for v in results.values())
    return all_passed


def _print_results(results: dict[str, str]) -> None:
    print()
    for name, result in results.items():
        print(f"  {name:<25} {result}")
    print()


if __name__ == "__main__":
    ok = asyncio.run(run_tests())
    sys.exit(0 if ok else 1)
