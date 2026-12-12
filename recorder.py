import asyncio
import base64
import json
import os
import sqlite3
import struct
import sys
import time
import aiohttp
import websockets

HELIUS_API_KEY = os.environ.get("HELIUS_API_KEY", "").strip()
if not HELIUS_API_KEY:
    print("[ERROR] متغیر HELIUS_API_KEY تنظیم نشده است!", flush=True)
    sys.exit(1)

RUN_MINUTES = int(os.environ.get("RUN_MINUTES", "300"))
HELIUS_RPC = f"https://mainnet.helius-rpc.com/?api-key={HELIUS_API_KEY}"
PUMPPORTAL_WS = "wss://pumpportal.fun/api/data"
DB_PATH = "pump_data.db"

POLL_INTERVAL_SEC = 4        # ۱۵ درخواست در دقیقه (~۱۳,۵۰۰ اعتبار در ۱۵ ساعت روزانه)
MAX_ACTIVE_CURVES = 100
DEAD_TOKEN_AGE_SEC = 180
MAX_CURVE_AGE_SEC = 2700
MAX_POST_MIG_SEC = 7200

active_curves = {}
migrated_tokens = {}
stats = {"tokens": 0, "snapshots": 0, "migrations": 0, "rpc_calls": 0}


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS tokens (
            mint TEXT PRIMARY KEY,
            bonding_curve TEXT,
            symbol TEXT,
            creator TEXT,
            created_at INTEGER,
            dev_buy_sol REAL,
            dev_pct REAL DEFAULT 0.0,
            initial_mc_sol REAL,
            migrated_at INTEGER DEFAULT NULL
        )
    """)
    try:
        c.execute("ALTER TABLE tokens ADD COLUMN dev_pct REAL DEFAULT 0.0")
    except sqlite3.OperationalError:
        pass

    c.execute("""
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT,
            ts INTEGER,
            v_sol REAL,
            v_tokens REAL,
            real_sol REAL,
            mc_sol REAL,
            complete INTEGER
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_snap_mint_ts ON snapshots(mint, ts)")
    conn.commit()
    return conn


def decode_bonding_curve(b64_data: str):
    raw = base64.b64decode(b64_data)
    if len(raw) < 49:
        return None
    v_tokens, v_sol, r_tokens, r_sol, total_supply, complete = struct.unpack_from("<QQQQQ?", raw, 8)
    v_sol_f = v_sol / 1e9
    v_tok_f = v_tokens / 1e6
    r_sol_f = r_sol / 1e9
    mc_sol = (v_sol_f * (total_supply / v_tokens)) if v_tokens > 0 else 0.0
    return v_sol_f, v_tok_f, r_sol_f, mc_sol, int(complete)


def prune_active_curves(now: int):
    to_remove = []
    for mint, info in active_curves.items():
        age = now - info["created_at"]
        if age > MAX_CURVE_AGE_SEC:
            to_remove.append(mint)
        elif age > DEAD_TOKEN_AGE_SEC and info["last_r_sol"] < 1.5:
            to_remove.append(mint)
    for m in to_remove:
        active_curves.pop(m, None)

    if len(active_curves) > MAX_ACTIVE_CURVES:
        sorted_mints = sorted(
            active_curves.items(),
            key=lambda kv: (kv[1]["last_r_sol"], kv[1]["created_at"]),
        )
        for m, _ in sorted_mints[: len(active_curves) - MAX_ACTIVE_CURVES]:
            active_curves.pop(m, None)


async def listen_pumpportal(conn):
    backoff = 1
    while True:
        try:
            async with websockets.connect(PUMPPORTAL_WS, ping_interval=20, ping_timeout=20) as ws:
                print("[WS] متصل شد به PumpPortal", flush=True)
                backoff = 1
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                await ws.send(json.dumps({"method": "subscribeMigration"}))

                while True:
                    msg = await asyncio.wait_for(ws.recv(), timeout=90)
                    data = json.loads(msg)
                    tx_type = data.get("txType")
                    mint = data.get("mint")
                    now = int(time.time())

                    if tx_type == "create" and mint and data.get("bondingCurveKey"):
                        curve = data["bondingCurveKey"]
                        dev_sol = float(data.get("solAmount") or 0.0)
                        init_mc = float(data.get("marketCapSol") or 0.0)
                        init_buy = float(data.get("initialBuy") or 0.0)
                        if init_buy > 1_000_000_000:
                            init_buy /= 1e6
                        dev_pct = (init_buy / 1_000_000_000) * 100.0 if init_buy > 0 else 0.0
                        symbol = str(data.get("symbol") or "")[:24]
                        creator = str(data.get("traderPublicKey") or "")

                        cur = conn.execute(
                            """INSERT OR IGNORE INTO tokens
                               (mint, bonding_curve, symbol, creator, created_at, dev_buy_sol, dev_pct, initial_mc_sol)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                            (mint, curve, symbol, creator, now, dev_sol, dev_pct, init_mc),
                        )
                        conn.commit()
                        if cur.rowcount > 0:
                            stats["tokens"] += 1

                        active_curves[mint] = {
                            "curve": curve,
                            "created_at": now,
                            "last_r_sol": dev_sol,
                            "last_mc_sol": init_mc,
                        }
                        prune_active_curves(now)

                    elif tx_type == "migrate" and mint:
                        conn.execute("UPDATE tokens SET migrated_at=? WHERE mint=?", (now, mint))
                        conn.commit()
                        active_curves.pop(mint, None)
                        migrated_tokens[mint] = now
                        stats["migrations"] += 1
                        print(f"[MIGRATE] {mint[:8]}... منتقل شد به PumpSwap", flush=True)

        except Exception as e:
            print(f"[WS] قطعی یا خطا ({type(e).__name__}: {e}) — تلاش مجدد تا {backoff}s...", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


async def poll_bonding_curves(conn, session: aiohttp.ClientSession):
    while True:
        await asyncio.sleep(POLL_INTERVAL_SEC)
        now = int(time.time())
        prune_active_curves(now)
        if not active_curves:
            continue

        items = list(active_curves.items())[:MAX_ACTIVE_CURVES]
        curves = [info["curve"] for _, info in items]
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getMultipleAccounts",
            "params": [curves, {"encoding": "base64"}],
        }

        try:
            async with session.post(HELIUS_RPC, json=payload, timeout=10) as resp:
                if resp.status != 200:
                    print(f"[RPC] کد خطای هلیوس: {resp.status}", flush=True)
                    continue
                res = await resp.json()
                stats["rpc_calls"] += 1
                accounts = res.get("result", {}).get("value", [])

            rows = []
            for (mint, info), acc in zip(items, accounts):
                if not acc or not acc.get("data"):
                    continue
                decoded = decode_bonding_curve(acc["data"][0])
                if not decoded:
                    continue
                v_sol, v_tok, r_sol, mc_sol, complete = decoded
                if complete == 0 and not (10.0 <= v_sol <= 500.0):
                    active_curves.pop(mint, None)
                    continue

                info["last_r_sol"] = r_sol
                info["last_mc_sol"] = mc_sol
                rows.append((mint, now, v_sol, v_tok, r_sol, mc_sol, complete))

                if complete == 1:
                    active_curves.pop(mint, None)
                    migrated_tokens.setdefault(mint, now)
                    conn.execute(
                        "UPDATE tokens SET migrated_at=COALESCE(migrated_at, ?) WHERE mint=?",
                        (now, mint),
                    )

            if rows:
                conn.executemany(
                    """INSERT INTO snapshots (mint, ts, v_sol, v_tokens, real_sol, mc_sol, complete)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    rows,
                )
                conn.commit()
                stats["snapshots"] += len(rows)
        except Exception as e:
            print(f"[RPC] خطا: {e}", flush=True)


async def poll_migrated_dexscreener(conn, session: aiohttp.ClientSession):
    while True:
        await asyncio.sleep(12)
        now = int(time.time())
        expired = [m for m, ts in migrated_tokens.items() if now - ts > MAX_POST_MIG_SEC]
        for m in expired:
            migrated_tokens.pop(m, None)

        mints = list(migrated_tokens.keys())
        if not mints:
            continue

        for i in range(0, len(mints), 30):
            batch = mints[i : i + 30]
            url = f"https://api.dexscreener.com/tokens/v1/solana/{','.join(batch)}"
            try:
                async with session.get(url, timeout=10) as resp:
                    if resp.status != 200:
                        continue
                    pairs = await resp.json()
                seen = {}
                for p in pairs:
                    m = p.get("baseToken", {}).get("address")
                    price_sol = float(p.get("priceNative") or 0.0)
                    if m and price_sol > 0 and m not in seen:
                        seen[m] = price_sol * 1_000_000_000
                if seen:
                    rows = [(m, now, 0.0, 0.0, 0.0, mc, 1) for m, mc in seen.items()]
                    conn.executemany(
                        """INSERT INTO snapshots (mint, ts, v_sol, v_tokens, real_sol, mc_sol, complete)
                           VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        rows,
                    )
                    conn.commit()
                    stats["snapshots"] += len(rows)
            except Exception as e:
                print(f"[DEX] خطا: {e}", flush=True)


async def heartbeat(start_ts: float):
    while True:
        await asyncio.sleep(300)  # گزارش هر ۵ دقیقه برای تمیز ماندن لاگ در اجرای ۵ ساعته
        elapsed = int((time.time() - start_ts) // 60)
        print(
            f"[STATUS] {elapsed}/{RUN_MINUTES}m | NewTokens: {stats['tokens']} | "
            f"Active: {len(active_curves)} | NewSnaps: {stats['snapshots']} | "
            f"Migrated: {stats['migrations']} | HeliusCalls: {stats['rpc_calls']}",
            flush=True,
        )


async def main():
    print(f"[START] شروع ضبط دیتا برای {RUN_MINUTES} دقیقه...", flush=True)
    conn = init_db()
    start_ts = time.time()
    async with aiohttp.ClientSession() as session:
        tasks = [
            asyncio.create_task(listen_pumpportal(conn)),
            asyncio.create_task(poll_bonding_curves(conn, session)),
            asyncio.create_task(poll_migrated_dexscreener(conn, session)),
            asyncio.create_task(heartbeat(start_ts)),
        ]
        await asyncio.sleep(RUN_MINUTES * 60)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # تخلیه کامل WAL به داخل فایل اصلی قبل از فشرده‌سازی و آپلود
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    conn.execute("PRAGMA journal_mode=DELETE;")
    conn.close()
    print(f"[DONE] پایان ضبط! آمار این نوبت: {stats}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
