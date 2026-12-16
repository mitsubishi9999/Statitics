import asyncio
import json
import os
import signal
import sqlite3
import time
import aiohttp
import websockets

from antirug import (
    init_antirug_table,
    parse_dex_pair,
    pick_best_amm_pair,
    run_antirug_check,
    save_antirug_row,
)

DB_PATH = os.getenv("DB_PATH", "pump_data.db")
RUN_SECONDS = int(os.getenv("RUN_SECONDS", "19800"))  # 5.5 hours
TRACK_MINUTES = int(os.getenv("TRACK_MINUTES", "90"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "10"))
ANTIRUG_DELAY_SEC = int(os.getenv("ANTIRUG_DELAY_SEC", "45"))

PUMPPORTAL_WS = "wss://pumpportal.fun/api/data"
DEX_BATCH_URL = "https://api.dexscreener.com/tokens/v1/solana/{mints}"


def init_db(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
    CREATE TABLE IF NOT EXISTS tokens (
        mint TEXT PRIMARY KEY,
        symbol TEXT,
        creator TEXT,
        created_at REAL,
        dev_buy_sol REAL,
        dev_pct REAL,
        initial_mc_sol REAL,
        migrated_at REAL,
        pool TEXT
    )
    """)
    conn.execute("""
    CREATE TABLE IF NOT EXISTS post_snapshots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        mint TEXT,
        ts REAL,
        dex_id TEXT,
        mc_sol REAL,
        mc_usd REAL,
        liq_usd REAL,
        vol_m5 REAL,
        buys_m5 INTEGER,
        sells_m5 INTEGER
    )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_post_mint_ts ON post_snapshots(mint, ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tokens_mig ON tokens(migrated_at)")
    init_antirug_table(conn)
    conn.commit()
    return conn


class Collector:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn
        self.stop_event = asyncio.Event()
        self.active_mints = {}
        self.checked_antirug = set()
        self.pending_antirug = set()
        self.stats = {"new_tokens": 0, "migrations": 0, "snapshots": 0, "antirug": 0}
        self._load_recent_state()

    def _load_recent_state(self):
        now = time.time()
        cutoff = now - TRACK_MINUTES * 60
        rows = self.conn.execute(
            "SELECT mint, migrated_at FROM tokens WHERE migrated_at IS NOT NULL AND migrated_at >= ?",
            (cutoff,),
        ).fetchall()
        for mint, mig_ts in rows:
            self.active_mints[mint] = float(mig_ts)
        checked = self.conn.execute("SELECT mint FROM antirug_checks").fetchall()
        self.checked_antirug = {r[0] for r in checked}
        print(
            f"[INIT] Resumed {len(self.active_mints)} active migrated tokens, "
            f"{len(self.checked_antirug)} antirug checks.",
            flush=True,
        )

    async def ws_loop(self):
        backoff = 2
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(
                    PUMPPORTAL_WS,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as ws:
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    await ws.send(json.dumps({"method": "subscribeMigration"}))
                    print("[WS] Connected to PumpPortal (newToken + migration).", flush=True)
                    backoff = 2
                    while not self.stop_event.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            continue
                        self._handle_ws_msg(raw)
            except Exception as e:
                if self.stop_event.is_set():
                    break
                print(f"[WS] Disconnected ({e}); reconnecting in {backoff}s...", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    def _handle_ws_msg(self, raw: str):
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if not isinstance(msg, dict):
            return
        mint = msg.get("mint")
        if not mint or not str(mint).endswith("pump"):
            return

        tx_type = str(msg.get("txType") or "").lower()
        now = time.time()

        if tx_type == "create":
            symbol = str(msg.get("symbol") or "")[:32]
            creator = str(msg.get("traderPublicKey") or "")
            dev_sol = float(msg.get("solAmount") or 0.0)
            init_buy = float(msg.get("initialBuy") or 0.0)
            dev_pct = round((init_buy / 1_000_000_000.0) * 100.0, 4) if init_buy > 0 else 0.0
            init_mc = float(msg.get("marketCapSol") or 0.0)
            self.conn.execute(
                """
                INSERT OR IGNORE INTO tokens
                (mint, symbol, creator, created_at, dev_buy_sol, dev_pct, initial_mc_sol, migrated_at, pool)
                VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL)
                """,
                (mint, symbol, creator, now, dev_sol, dev_pct, init_mc),
            )
            self.stats["new_tokens"] += 1
            if self.stats["new_tokens"] % 20 == 0:
                self.conn.commit()

        elif tx_type == "migrate" or ("pool" in msg and tx_type != "create" and "initialBuy" not in msg):
            pool = str(msg.get("pool") or "pumpswap")
            cur = self.conn.execute("SELECT 1 FROM tokens WHERE mint=?", (mint,)).fetchone()
            if cur:
                self.conn.execute(
                    "UPDATE tokens SET migrated_at=COALESCE(migrated_at, ?), pool=? WHERE mint=?",
                    (now, pool, mint),
                )
            else:
                self.conn.execute(
                    """
                    INSERT OR IGNORE INTO tokens
                    (mint, symbol, creator, created_at, dev_buy_sol, dev_pct, initial_mc_sol, migrated_at, pool)
                    VALUES (?, '', '', NULL, NULL, NULL, NULL, ?, ?)
                    """,
                    (mint, now, pool),
                )
            self.conn.commit()
            if mint not in self.active_mints:
                self.active_mints[mint] = now
                self.stats["migrations"] += 1
                print(f"[MIG] {mint[:10]}.. pool={pool} active={len(self.active_mints)}", flush=True)

    async def poll_loop(self, session: aiohttp.ClientSession):
        while not self.stop_event.is_set():
            t_start = time.time()
            now = t_start
            cutoff = now - TRACK_MINUTES * 60

            for m in [m for m, ts in self.active_mints.items() if ts < cutoff]:
                del self.active_mints[m]

            for m, mig_ts in list(self.active_mints.items()):
                if (
                    m not in self.checked_antirug
                    and m not in self.pending_antirug
                    and (now - mig_ts) >= ANTIRUG_DELAY_SEC
                ):
                    self.pending_antirug.add(m)
                    asyncio.create_task(self._run_antirug_task(session, m))

            mints = list(self.active_mints.keys())
            if mints:
                rows_to_insert = []
                for i in range(0, len(mints), 30):
                    batch = mints[i:i + 30]
                    url = DEX_BATCH_URL.format(mints=",".join(batch))
                    try:
                        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                            if resp.status != 200:
                                continue
                            data = await resp.json(content_type=None)
                    except Exception:
                        continue
                    if not isinstance(data, list):
                        continue
                    by_mint = {}
                    for p in data:
                        if not isinstance(p, dict):
                            continue
                        addr = (p.get("baseToken") or {}).get("address")
                        if addr:
                            by_mint.setdefault(addr, []).append(p)
                    snap_ts = time.time()
                    for m in batch:
                        pair = pick_best_amm_pair(by_mint.get(m, []), m)
                        if not pair:
                            continue
                        d = parse_dex_pair(pair)
                        if d["ds_dex_id"].lower() == "pumpfun":
                            continue
                        if d["ds_mc_sol"] <= 0 and d["ds_mc_usd"] <= 0:
                            continue
                        rows_to_insert.append((
                            m, snap_ts, d["ds_dex_id"], d["ds_mc_sol"], d["ds_mc_usd"],
                            d["ds_liq_usd"], d["ds_vol_m5"], d["ds_buys_m5"], d["ds_sells_m5"],
                        ))
                    if i + 30 < len(mints):
                        await asyncio.sleep(0.25)

                if rows_to_insert:
                    self.conn.executemany(
                        """
                        INSERT INTO post_snapshots
                        (mint, ts, dex_id, mc_sol, mc_usd, liq_usd, vol_m5, buys_m5, sells_m5)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        rows_to_insert,
                    )
                    self.conn.commit()
                    self.stats["snapshots"] += len(rows_to_insert)

            elapsed = time.time() - t_start
            await asyncio.sleep(max(1.0, POLL_INTERVAL - elapsed))

    async def _run_antirug_task(self, session: aiohttp.ClientSession, mint: str):
        try:
            row = await run_antirug_check(session, mint, run_rpc_cluster=True)
            save_antirug_row(self.conn, row)
            self.checked_antirug.add(mint)
            self.stats["antirug"] += 1
            print(
                f"[ANTIRUG] {mint[:10]}.. score={row.get('rc_score')} top10={row.get('top10_pct')}% "
                f"ins={row.get('insiders_detected')} fresh={row.get('fresh_wallet_cnt')} "
                f"shared={row.get('shared_funder_cnt')} liq=${row.get('ds_liq_usd', 0):.0f}",
                flush=True,
            )
        except Exception as e:
            print(f"[ANTIRUG] Error for {mint[:10]}: {e}", flush=True)
        finally:
            self.pending_antirug.discard(mint)

    async def heartbeat_loop(self, deadline: float):
        while not self.stop_event.is_set():
            rem = int(deadline - time.time())
            if rem <= 0:
                print("[TIMER] Session duration reached. Shutting down cleanly...", flush=True)
                self.stop_event.set()
                break
            await asyncio.sleep(min(300, max(1, rem)))
            if not self.stop_event.is_set():
                print(
                    f"[STAT] rem={rem//60}m | new={self.stats['new_tokens']} | "
                    f"mig={self.stats['migrations']} | active={len(self.active_mints)} | "
                    f"snaps={self.stats['snapshots']} | antirug={self.stats['antirug']}",
                    flush=True,
                )

    async def run(self):
        deadline = time.time() + RUN_SECONDS
        headers = {"Accept": "application/json", "User-Agent": "pump-antirug-v2/1.0"}
        async with aiohttp.ClientSession(headers=headers) as session:
            tasks = [
                asyncio.create_task(self.ws_loop()),
                asyncio.create_task(self.poll_loop(session)),
                asyncio.create_task(self.heartbeat_loop(deadline)),
            ]
            await self.stop_event.wait()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        self.conn.commit()
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        self.conn.close()
        print(f"[DONE] Clean exit. Final stats: {self.stats}", flush=True)


def main():
    conn = init_db(DB_PATH)
    collector = Collector(conn)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, collector.stop_event.set)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(collector.run())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
