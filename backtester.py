import sqlite3
from datetime import datetime, timezone
from itertools import product

DB_PATH = "pump_data.db"

POSITION_SIZE_SOL = 0.20
PUMP_FEE_RATE = 0.0125     # کارمزد واقعی Pump.fun (0.95% پروتکل + 0.30% سازنده)
PRIORITY_ROUNDTRIP = 0.004 # کارمزد شبکه + Jito Tip رفت‌وبرگشت
POST_MIG_SLIPPAGE = 0.025
MAX_SNAP_GAP_SEC = 30      # جلوگیری از خطای گپ زمانی بین دو اسنپ‌شات


def load_data():
    conn = sqlite3.connect(DB_PATH)
    tokens = conn.execute(
        "SELECT mint, symbol, created_at, dev_buy_sol, migrated_at FROM tokens"
    ).fetchall()
    snaps_by_mint = {}
    for row in conn.execute(
        "SELECT mint, ts, v_sol, v_tokens, mc_sol, complete FROM snapshots ORDER BY mint, ts"
    ):
        snaps_by_mint.setdefault(row[0], []).append(row[1:])
    conn.close()
    return tokens, snaps_by_mint


def sim_buy(sol_in, v_sol, v_tok):
    net_sol = sol_in * (1 - PUMP_FEE_RATE)
    return (net_sol * v_tok) / (v_sol + net_sol)


def sim_sell(tok_in, v_sol, v_tok, mc_sol, complete):
    if complete == 0 and v_sol > 0 and v_tok > 0:
        raw_sol = (tok_in * v_sol) / (v_tok + tok_in)
        return raw_sol * (1 - PUMP_FEE_RATE)
    token_price_sol = mc_sol / 1_000_000_000
    return (tok_in * token_price_sol) * (1 - POST_MIG_SLIPPAGE)


def run_strategy(tokens, snaps_by_mint, entry_mc, max_dev_sol, sl_pct, tp1_mult, trail_pct, target_mult):
    pnls = []
    hourly_pnl = {h: 0.0 for h in range(24)}

    for mint, symbol, created_at, dev_buy, _ in tokens:
        if dev_buy > max_dev_sol:
            continue
        snaps = snaps_by_mint.get(mint)
        if not snaps or len(snaps) < 3:
            continue

        entry_idx = None
        for i, (ts, v_sol, v_tok, mc_sol, complete) in enumerate(snaps[:-1]):
            if ts - created_at > 300:
                break
            if complete == 0 and mc_sol >= entry_mc and v_sol > 0:
                if snaps[i + 1][0] - ts <= MAX_SNAP_GAP_SEC:
                    entry_idx = i + 1
                break

        if entry_idx is None:
            continue

        e_ts, e_vsol, e_vtok, e_mc, e_comp = snaps[entry_idx]
        if e_comp == 1 or e_vsol <= 0 or e_vtok <= 0:
            continue

        tokens_held = sim_buy(POSITION_SIZE_SOL, e_vsol, e_vtok)
        sol_recovered = 0.0
        tp1_done = False
        peak_mc = e_mc
        prev_ts = e_ts

        for ts, v_sol, v_tok, mc_sol, complete in snaps[entry_idx + 1 :]:
            if ts - prev_ts > MAX_SNAP_GAP_SEC:
                break
            prev_ts = ts
            if mc_sol <= 0:
                continue
            peak_mc = max(peak_mc, mc_sol)
            mult = mc_sol / e_mc

            if not tp1_done and mult >= tp1_mult:
                half = tokens_held * 0.5
                sol_recovered += sim_sell(half, v_sol, v_tok, mc_sol, complete)
                tokens_held -= half
                tp1_done = True

            hit_target = mult >= target_mult
            hit_sl = (not tp1_done) and (mult <= (1 - sl_pct))
            hit_trail = tp1_done and (mc_sol <= peak_mc * (1 - trail_pct))

            if hit_target or hit_sl or hit_trail:
                sol_recovered += sim_sell(tokens_held, v_sol, v_tok, mc_sol, complete)
                tokens_held = 0.0
                break

        if tokens_held > 0:
            _, lv, lt, lmc, lcomp = snaps[-1]
            sol_recovered += sim_sell(tokens_held, lv, lt, lmc, lcomp)

        net_pnl = sol_recovered - POSITION_SIZE_SOL - PRIORITY_ROUNDTRIP
        pnls.append(net_pnl)
        hour_utc = datetime.fromtimestamp(e_ts, tz=timezone.utc).hour
        hourly_pnl[hour_utc] += net_pnl

    if len(pnls) < 3:
        return None

    total_pnl = sum(pnls)
    adj_pnl = total_pnl - max(pnls)
    wins = sum(1 for x in pnls if x > 0)
    equity, peak_eq, max_dd = 0.0, 0.0, 0.0
    for x in pnls:
        equity += x
        peak_eq = max(peak_eq, equity)
        max_dd = max(max_dd, peak_eq - equity)

    return {
        "trades": len(pnls),
        "win_rate": (wins / len(pnls)) * 100,
        "total_pnl": total_pnl,
        "adj_pnl": adj_pnl,
        "max_dd": max_dd,
        "hourly": hourly_pnl,
    }


def main():
    tokens, snaps_by_mint = load_data()
    total_snaps = sum(len(v) for v in snaps_by_mint.values())
    migrated = sum(1 for t in tokens if t[4] is not None)
    print(f"کل توکن‌ها: {len(tokens)} | دارای تاریخچه: {len(snaps_by_mint)} | کل اسنپ‌شات‌ها: {total_snaps} | مهاجرت‌کرده: {migrated}\n")

    # نمایش ۵ توکن با بیشترین رشد مارکت‌کپ برای اطمینان از سلامت ضبط
    movers = []
    for mint, symbol, _, dev_buy, _ in tokens:
        snaps = snaps_by_mint.get(mint)
        if snaps and len(snaps) >= 2:
            start_mc = snaps[0][3]
            max_mc = max(s[3] for s in snaps)
            if start_mc > 0:
                movers.append((max_mc / start_mc, max_mc, symbol, mint[:8], dev_buy))
    movers.sort(reverse=True)
    if movers:
        print("۵ رشد برتر ثبت‌شده در این تست:")
        for mult, max_mc, sym, short_m, dev in movers[:5]:
            print(f"  - {sym or short_m} ({short_m}...) | رشد: {mult:.2f}x | اوج MC: {max_mc:.1f} SOL | خرید Dev: {dev:.2f} SOL")
        print()

    grid = product(
        [32, 40, 50],
        [1.5, 3.5],
        [0.30, 0.45],
        [2.5],
        [0.35],
        [12.0, 20.0],
    )

    results = []
    for params in grid:
        res = run_strategy(tokens, snaps_by_mint, *params)
        if res:
            results.append((params, res))

    if not results:
        print("هنوز تعداد معاملات برای مقایسه آماری کم است (حداقل ۳ معامله در هر استراتژی لازم است).")
        return

    results.sort(key=lambda x: x[1]["adj_pnl"], reverse=True)
    print(f"{'Params (MC,Dev,SL,TP1,Trl,Tgt)':<32} | {'Trd':>4} | {'WR%':>5} | {'PnL(SOL)':>9} | {'AdjPnL':>8} | {'MaxDD':>6}")
    print("-" * 80)
    for params, r in results[:10]:
        print(
            f"{str(params):<32} | {r['trades']:>4} | {r['win_rate']:>5.1f} | "
            f"{r['total_pnl']:>+9.3f} | {r['adj_pnl']:>+8.3f} | {r['max_dd']:>6.3f}"
        )


if __name__ == "__main__":
    main()
