import asyncio
import os
import sqlite3
import time
import aiohttp

RUGCHECK_URL = "https://api.rugcheck.xyz/v1/tokens/{mint}/report"
DEXSCREENER_URL = "https://api.dexscreener.com/tokens/v1/solana/{mint}"
RPC_URL = os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")
WSOL_MINT = "So11111111111111111111111111111111111111112"

KNOWN_CEX_EXCLUSIONS = {
    "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9",  # Binance 2
    "2ojv9BAiHUrvsm9gxDe7fJSzbNZSJcxZvf8dqmWGHG8S",  # Binance 3
    "H8sMJSCQxfKiFTCfDR3DUMLPwcRbM61LGFJ8N4dK3WjS",  # Coinbase
    "GJRs4FwHtemZ5ZE9x3FNvJ8TMwitKTh21yxdRPqn7npE",  # Coinbase 2
    "5VCwKtCXgCJ6kit5FybXjvriW3xELsFDhYrPSqtJNmcD",  # OKX
    "AC5RDfQFmDS1deWZos921JfqscXdByf8BKHs5ACWjtW2",  # Bybit
    "BmFdpraQhkiDQE6SnfG5omcA1VwzqfXrwtNYBwWTymy6",  # KuCoin
}

_RPC_SEM = None


def _get_rpc_sem():
    global _RPC_SEM
    if _RPC_SEM is None:
        _RPC_SEM = asyncio.Semaphore(1)
    return _RPC_SEM


def init_antirug_table(conn: sqlite3.Connection):
    conn.execute("""
    CREATE TABLE IF NOT EXISTS antirug_checks (
        mint TEXT PRIMARY KEY,
        checked_at REAL,
        rc_score INTEGER,
        rc_score_norm REAL,
        total_holders INTEGER,
        top1_pct REAL,
        top5_pct REAL,
        top10_pct REAL,
        insiders_detected INTEGER,
        insider_pct REAL,
        creator_pct REAL,
        lp_locked_pct REAL,
        risk_count INTEGER,
        risk_flags TEXT,
        ds_dex_id TEXT,
        ds_mc_usd REAL,
        ds_mc_sol REAL,
        ds_liq_usd REAL,
        ds_vol_m5 REAL,
        ds_buys_m5 INTEGER,
        ds_sells_m5 INTEGER,
        shared_funder_cnt INTEGER,
        fresh_wallet_cnt INTEGER,
        bundle_slot_cnt INTEGER
    )
    """)
    conn.commit()


async def _get_json(session: aiohttp.ClientSession, url: str, timeout: int = 12, retries: int = 2):
    for attempt in range(retries + 1):
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
                if resp.status == 200:
                    return await resp.json(content_type=None)
                if resp.status in (429, 500, 502, 503, 504) and attempt < retries:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                return None
        except Exception:
            if attempt < retries:
                await asyncio.sleep(1.0)
                continue
            return None
    return None


async def _rpc(session: aiohttp.ClientSession, method: str, params: list):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    for attempt in range(2):
        try:
            async with session.post(
                RPC_URL,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    return (data or {}).get("result")
                if resp.status == 429 and attempt == 0:
                    await asyncio.sleep(2.0)
                    continue
                return None
        except Exception:
            if attempt == 0:
                await asyncio.sleep(1.0)
                continue
            return None
    return None


def pick_best_amm_pair(pairs: list, mint: str):
    if not isinstance(pairs, list) or not pairs:
        return None
    sol_pairs = [
        p for p in pairs
        if isinstance(p, dict)
        and p.get("chainId") == "solana"
        and (p.get("baseToken") or {}).get("address") == mint
    ]
    if not sol_pairs:
        return None
    amm_pairs = [p for p in sol_pairs if str(p.get("dexId", "")).lower() != "pumpfun"]
    pool = amm_pairs if amm_pairs else sol_pairs
    return max(pool, key=lambda p: float((p.get("liquidity") or {}).get("usd") or 0.0))


def parse_dex_pair(pair: dict):
    if not isinstance(pair, dict):
        return {}
    m5 = (pair.get("txns") or {}).get("m5") or {}
    quote_addr = (pair.get("quoteToken") or {}).get("address")
    price_native = float(pair.get("priceNative") or 0.0)
    mc_sol = (price_native * 1_000_000_000.0) if (quote_addr == WSOL_MINT and price_native > 0) else 0.0
    return {
        "ds_dex_id": str(pair.get("dexId") or ""),
        "ds_mc_usd": float(pair.get("marketCap") or pair.get("fdv") or 0.0),
        "ds_mc_sol": round(mc_sol, 4) if mc_sol > 0 else 0.0,
        "ds_liq_usd": float((pair.get("liquidity") or {}).get("usd") or 0.0),
        "ds_vol_m5": float((pair.get("volume") or {}).get("m5") or 0.0),
        "ds_buys_m5": int(m5.get("buys") or 0),
        "ds_sells_m5": int(m5.get("sells") or 0),
    }


def _parse_rugcheck(rc: dict):
    if not isinstance(rc, dict):
        return {}, []
    excl = set()
    known = rc.get("knownAccounts") or {}
    if isinstance(known, dict):
        for addr, meta in known.items():
            t = str((meta or {}).get("type", "")).upper()
            name = str((meta or {}).get("name", "")).lower()
            if any(k in t for k in ("AMM", "POOL", "LOCKER", "CURVE", "DEX", "BURN")) or any(
                k in name for k in ("pump", "raydium", "pumpswap", "pool", "vault", "locker", "burn")
            ):
                excl.add(addr)
    for m in (rc.get("markets") or []):
        if isinstance(m, dict):
            for key in ("pubkey", "marketAuthority", "mintLP"):
                if m.get(key):
                    excl.add(m[key])
            lp = m.get("lp") or {}
            if isinstance(lp, dict):
                for key in ("baseAddress", "quoteAddress", "lpMint"):
                    if lp.get(key):
                        excl.add(lp[key])

    holders = rc.get("topHolders") or []
    real = [
        h for h in holders
        if isinstance(h, dict) and h.get("owner") not in excl and h.get("address") not in excl
    ]

    raw_sum = sum(float(x.get("pct") or 0) for x in holders[:10])
    scale = 100.0 if (0 < raw_sum <= 1.05) else 1.0

    def _pct(h):
        v = h.get("pct")
        return float(v) * scale if v is not None else 0.0

    top1 = _pct(real[0]) if len(real) >= 1 else None
    top5 = sum(_pct(h) for h in real[:5]) if real else None
    top10 = sum(_pct(h) for h in real[:10]) if real else None
    insider_holders = [h for h in real if h.get("insider")]
    insider_pct = sum(_pct(h) for h in insider_holders) if real else 0.0
    insiders_detected = max(int(rc.get("graphInsidersDetected") or 0), len(insider_holders))

    lp_locked = None
    for m in (rc.get("markets") or []):
        lp = (m or {}).get("lp") or {}
        if lp.get("lpLockedPct") is not None:
            val = float(lp["lpLockedPct"])
            lp_locked = val * 100.0 if val <= 1.0 else val
            break

    creator_pct = None
    supply = (rc.get("token") or {}).get("supply")
    c_bal = rc.get("creatorBalance")
    if supply and c_bal is not None and float(supply) > 0:
        creator_pct = (float(c_bal) / float(supply)) * 100.0

    risks = rc.get("risks") or []
    risk_names = [str(r.get("name", "")) for r in risks if isinstance(r, dict)]
    top_owners = [h.get("owner") for h in real[:8] if h.get("owner")]

    return {
        "rc_score": int(rc.get("score") or 0),
        "rc_score_norm": float(rc.get("score_normalised") or 0.0),
        "total_holders": int(rc.get("totalHolders") or 0),
        "top1_pct": round(top1, 2) if top1 is not None else None,
        "top5_pct": round(top5, 2) if top5 is not None else None,
        "top10_pct": round(top10, 2) if top10 is not None else None,
        "insiders_detected": insiders_detected,
        "insider_pct": round(insider_pct, 2),
        "creator_pct": round(creator_pct, 2) if creator_pct is not None else None,
        "lp_locked_pct": round(lp_locked, 2) if lp_locked is not None else None,
        "risk_count": len(risk_names),
        "risk_flags": "|".join(risk_names[:8]),
    }, top_owners


async def _check_onchain_clusters(session: aiohttp.ClientSession, mint: str, top_owners: list):
    shared_funder_cnt = 0
    fresh_wallet_cnt = 0
    bundle_slot_cnt = 0

    async with _get_rpc_sem():
        sigs = await _rpc(session, "getSignaturesForAddress", [mint, {"limit": 40}])
        if isinstance(sigs, list) and sigs:
            slots = [s.get("slot") for s in sigs if s.get("slot")]
            if slots:
                min_slot = min(slots)
                bundle_slot_cnt = sum(1 for sl in slots if sl <= min_slot + 1)

        funders = {}
        for w in top_owners[:8]:
            wsigs = await _rpc(session, "getSignaturesForAddress", [w, {"limit": 20}])
            if not isinstance(wsigs, list) or not wsigs:
                await asyncio.sleep(0.3)
                continue
            if len(wsigs) <= 15:
                fresh_wallet_cnt += 1
            if len(wsigs) < 20:
                oldest_sig = wsigs[-1].get("signature")
                tx = await _rpc(
                    session,
                    "getTransaction",
                    [oldest_sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}],
                )
                keys = (((tx or {}).get("transaction") or {}).get("message") or {}).get("accountKeys") or []
                if keys:
                    funder = keys[0].get("pubkey") if isinstance(keys[0], dict) else keys[0]
                    if funder and funder != w and funder not in KNOWN_CEX_EXCLUSIONS:
                        funders[funder] = funders.get(funder, 0) + 1
            await asyncio.sleep(0.35)

    shared_funder_cnt = sum(cnt for cnt in funders.values() if cnt >= 2)
    return {
        "shared_funder_cnt": shared_funder_cnt,
        "fresh_wallet_cnt": fresh_wallet_cnt,
        "bundle_slot_cnt": bundle_slot_cnt,
    }


async def run_antirug_check(session: aiohttp.ClientSession, mint: str, run_rpc_cluster: bool = True):
    rc_raw, ds_raw = await asyncio.gather(
        _get_json(session, RUGCHECK_URL.format(mint=mint)),
        _get_json(session, DEXSCREENER_URL.format(mint=mint)),
    )
    rc_data, top_owners = _parse_rugcheck(rc_raw)
    pair = pick_best_amm_pair(ds_raw, mint)
    ds_data = parse_dex_pair(pair)
    rpc_data = (
        await _check_onchain_clusters(session, mint, top_owners)
        if (run_rpc_cluster and top_owners)
        else {"shared_funder_cnt": None, "fresh_wallet_cnt": None, "bundle_slot_cnt": None}
    )
    return {"mint": mint, "checked_at": time.time(), **rc_data, **ds_data, **rpc_data}


def save_antirug_row(conn: sqlite3.Connection, row: dict):
    cols = [
        "mint", "checked_at", "rc_score", "rc_score_norm", "total_holders",
        "top1_pct", "top5_pct", "top10_pct", "insiders_detected", "insider_pct",
        "creator_pct", "lp_locked_pct", "risk_count", "risk_flags",
        "ds_dex_id", "ds_mc_usd", "ds_mc_sol", "ds_liq_usd",
        "ds_vol_m5", "ds_buys_m5", "ds_sells_m5",
        "shared_funder_cnt", "fresh_wallet_cnt", "bundle_slot_cnt",
    ]
    placeholders = ",".join("?" for _ in cols)
    conn.execute(
        f"INSERT OR REPLACE INTO antirug_checks ({','.join(cols)}) VALUES ({placeholders})",
        [row.get(c) for c in cols],
    )
    conn.commit()
