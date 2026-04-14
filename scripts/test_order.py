#!/usr/bin/env python3
"""
Tradovate Demo Order Execution Test
=====================================
Places a 1-lot Market Buy on NQ, waits for fill, then flattens.

WARNING: Only runs against TRADOVATE_ENV=demo. Aborts on live.

Usage:
    python scripts/test_order.py
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import aiohttp
import websockets

from config.settings import load_settings
from tradovate.auth import TradovateAuth, _generate_device_id
from tradovate.models import AccessTokenRequest


async def run_order_test() -> None:
    settings = load_settings("config.yaml")

    # Safety check
    if settings.env != "demo":
        print("ERROR: TRADOVATE_ENV must be 'demo' to run this test. Aborting.")
        sys.exit(1)

    print("\nTradovate Demo Order Test")
    print("=" * 50)
    print(f"Environment : {settings.env}")
    print(f"Symbol      : {settings.strategy.symbol}")
    print()

    async with aiohttp.ClientSession() as session:

        # ------------------------------------------------------------------ #
        # Step 1: Authenticate
        # ------------------------------------------------------------------ #
        print("Step 1: Authenticating...")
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
        async with session.post(
            f"{settings.rest_base_url}/auth/accessTokenRequest",
            json=payload.model_dump(),
            headers={"Content-Type": "application/json"},
        ) as resp:
            auth_data = await resp.json()

        if auth_data.get("errorText"):
            print(f"  Auth FAILED: {auth_data['errorText']}")
            sys.exit(1)

        access_token = auth_data["accessToken"]
        print(f"  Authenticated (token expires: {auth_data.get('expirationTime')})")

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

        # ------------------------------------------------------------------ #
        # Step 2: Fetch account
        # ------------------------------------------------------------------ #
        print("Step 2: Fetching account...")
        async with session.get(
            f"{settings.rest_base_url}/account/list", headers=headers
        ) as resp:
            accounts = await resp.json()

        if not accounts:
            print("  No accounts found. Aborting.")
            sys.exit(1)

        account = next((a for a in accounts if a.get("active")), accounts[0])
        account_spec = account["name"]
        account_id = account["id"]
        print(f"  Account: {account_spec} (id={account_id})")

        # ------------------------------------------------------------------ #
        # Step 3: Resolve contract
        # ------------------------------------------------------------------ #
        symbol = settings.strategy.symbol
        print(f"Step 3: Looking up contract '{symbol}'...")
        async with session.get(
            f"{settings.rest_base_url}/contract/find",
            params={"name": symbol},
            headers=headers,
        ) as resp:
            contract = await resp.json()

        if isinstance(contract, list):
            contract = contract[0] if contract else {}
        if not contract or not contract.get("id"):
            print(f"  Contract '{symbol}' not found. Aborting.")
            sys.exit(1)

        contract_name = contract["name"]
        print(f"  Resolved: {contract_name} (id={contract['id']})")

        # ------------------------------------------------------------------ #
        # Step 4: Connect trading WebSocket and listen for fills
        # ------------------------------------------------------------------ #
        print("Step 4: Connecting trading WebSocket...")
        fill_event = asyncio.Event()
        fill_data: dict = {}

        async def listen_for_fill(ws):
            """Listen on the trading WS until a fill arrives."""
            async for raw_msg in ws:
                if raw_msg == "h":
                    continue
                if raw_msg.startswith("a"):
                    try:
                        frames = json.loads(raw_msg[1:])
                        for frame in frames:
                            if frame.get("e") in ("fill", "executionReport"):
                                fill_data.update(frame.get("d", frame))
                                fill_event.set()
                                return
                    except (json.JSONDecodeError, TypeError):
                        pass

        async with websockets.connect(settings.ws_trading_url, open_timeout=10) as ws:
            raw = await asyncio.wait_for(ws.recv(), timeout=5)
            if raw.startswith("o"):
                await ws.send(f"authorize\n0\n\n{access_token}")

            raw = await asyncio.wait_for(ws.recv(), timeout=5)
            print("  Trading WS authorized")

            # Start WS listener in background
            listen_task = asyncio.create_task(listen_for_fill(ws))

            # ------------------------------------------------------------------ #
            # Step 5: Place Market Buy
            # ------------------------------------------------------------------ #
            print(f"\nStep 5: Placing Market Buy 1x {contract_name}...")
            buy_order = {
                "accountSpec": account_spec,
                "accountId": account_id,
                "action": "Buy",
                "symbol": contract_name,
                "orderQty": 1,
                "orderType": "Market",
                "timeInForce": "Day",
                "isAutomated": True,
            }
            async with session.post(
                f"{settings.rest_base_url}/order/placeOrder",
                json=buy_order,
                headers=headers,
            ) as resp:
                order_resp = await resp.json()

            print(f"  Order response: {order_resp}")
            buy_order_id = order_resp.get("orderId")

            if order_resp.get("errorText") or order_resp.get("failureReason"):
                error = order_resp.get("errorText") or order_resp.get("failureReason")
                print(f"  Order FAILED: {error}")
                listen_task.cancel()
                sys.exit(1)

            # ------------------------------------------------------------------ #
            # Step 6: Wait for fill
            # ------------------------------------------------------------------ #
            print("Step 6: Waiting for fill (10s timeout)...")
            try:
                await asyncio.wait_for(fill_event.wait(), timeout=10)
                fill_price = fill_data.get("price", fill_data.get("avgPx", "?"))
                fill_qty = fill_data.get("qty", fill_data.get("cumQty", "?"))
                print(f"  FILLED: {fill_qty} contract(s) @ {fill_price}")
            except asyncio.TimeoutError:
                print("  Fill not received within 10s (demo may process asynchronously)")
                fill_price = None

            listen_task.cancel()

            # ------------------------------------------------------------------ #
            # Step 7: Flatten position
            # ------------------------------------------------------------------ #
            print(f"\nStep 7: Flattening position (Market Sell 1x {contract_name})...")
            sell_order = {
                "accountSpec": account_spec,
                "accountId": account_id,
                "action": "Sell",
                "symbol": contract_name,
                "orderQty": 1,
                "orderType": "Market",
                "timeInForce": "Day",
                "isAutomated": True,
            }
            async with session.post(
                f"{settings.rest_base_url}/order/placeOrder",
                json=sell_order,
                headers=headers,
            ) as resp:
                sell_resp = await resp.json()

            sell_order_id = sell_resp.get("orderId")
            print(f"  Sell order response: {sell_resp}")

            print()
            print("=" * 50)
            print("Order test complete.")
            print(f"  Buy  orderId : {buy_order_id}")
            print(f"  Sell orderId : {sell_order_id}")
            if fill_price:
                print(f"  Fill price   : {fill_price}")
            print("=" * 50)


if __name__ == "__main__":
    asyncio.run(run_order_test())
