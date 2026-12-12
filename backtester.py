import sqlite3
from datetime import datetime, timezone
from itertools import product

DB_PATH = "pump_data.db"

POSITION_SIZE_SOL = 0.20
PUMP_FEE_RATE = 0.0125     # کارمزد واقعی Pump.fun
PRIORITY_ROUNDTRIP = 0.004 # کارمزد شبکه + Jito Tip رفت‌وبرگشت
POST_MIG_SLIPPAGE = 0.025
MAX_SNAP_GAP_SEC = 35


def load_data():
    conn = sqlite3.connect(DB_PATH)
    tokens = conn.execute(
        "SELECT mint, symbol, created_at, dev_buy_sol, migrated_at FROM tokens"
    ).fetchall()
    snaps_by_mint = {}
    for row in conn.execute(
        "SELECT mint, ts, v_sol, v_tokens, real_sol, mc_sol, complete FROM snapshots ORDER BY mint, ts"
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


def run_strategy(tokens, snaps_by_mint, entry_mc, min_vel_sol, max_dev_sol, sl_pct, tp1_mult, trail_pct, target_mult):
    trades = []  # (entry_ts, net_pnl)
    hourly_pnl = {h: 0.0 for h in range(24)}

    for mint, symbol, created_at, dev_buy, _ in tokens:
        if dev_buy > max_dev_sol:
            continue
        snaps = snaps_by_mint.get(mint)
        if not snaps or len(snaps) < 3:
            continue

        entry_idx = None
        pre_peak_mc = 0.0
        for i, (ts, v_sol, v_tok, r_sol, mc_sol, complete) in enumerate(snaps[:-1]):
            if ts - created_at > 300:
                break
            if mc_sol > pre_peak_mc:
                pre_peak_mc = mc_sol

            # محاسبه سرعت ورود نقدینگی واقعی در ۳۰ ثانیه اخیر
            past_r_sol = r_sol
            for j in range(i - 1, -1, -1):
                if ts - snaps[j][0] <= 35:
                    past_r_sol = snaps[j][3]
                else:
                    break
            inflow_30s = r_sol - past_r_sol

            # جلوگیری از خرید روی ریزش بعد از اسپایک
            not_dumping = (pre_peak_mc == 0) or (mc_sol >= pre_peak_mc * 0.85)

            if (
                complete == 0
                and mc_sol >= entry_mc
                and v_sol > 0
                and inflow_30s >= min_vel_sol
                and not_dumping
            ):
                if snaps[i + 1][0] - ts <= MAX_SNAP_GAP_SEC:
                    entry_idx = i + 1
                break

        if entry_idx is None:
            continue

        e_ts, e_vsol, e_vtok, _, e_mc, e_comp = snaps[entry_idx]
        if e_comp == 1 or e_vsol <= 0 or e_vtok <= 0:
            continue

        tokens_held = sim_buy(POSITION_SIZE_SOL, e_vsol, e_vtok)
        sol_recovered = 0.0
        tp1_done = False
        peak_mc = e_mc
        prev_ts = e_ts
        last_valid = (e_vsol, e_vtok, e_mc, e_comp)

        for ts, v_sol, v_tok, r_sol, mc_sol, complete in snaps[entry_idx + 1 :]:
            if ts - prev_ts > MAX_SNAP_GAP_SEC:
                # بستن روی آخرین قیمت معتبر قبل از گپ زمانی
                lv, lt, lmc, lcomp = last_valid
                sol_recovered += sim_sell(tokens_held, lv, lt, lmc, lcomp)
                tokens_held = 0.0
                break
            prev_ts = ts
            if mc_sol <= 0:
                continue
            last_valid = (v_sol, v_tok, mc_sol, complete)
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
            lv, lt, lmc, lcomp = last_valid
            sol_recovered += sim_sell(tokens_held, lv, lt, lmc, lcomp)

        net_pnl = sol_recovered - POSITION_SIZE_SOL - PRIORITY_ROUNDTRIP
        trades.append((e_ts, net_pnl))
        hour_utc = datetime.fromtimestamp(e_ts, tz=timezone.utc).hour
        hourly_pnl[hour_utc] += net_pnl

    if len(trades) < 5:
        return None

    trades.sort(key=lambda x: x[0])
    pnls = [x[1] for x in trades]
    mid = len(pnls) // 2
    h1_pnl = sum(pnls[:mid])
    h2_pnl = sum(pnls[mid:])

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
        "h1_pnl": h1_pnl,
        "h2_pnl": h2_pnl,
        "max_dd": max_dd,
        "hourly": hourly_pnl,
    }


def main():
    tokens, snaps_by_mint = load_data()
    total_snaps = sum(len(v) for v in snaps_by_mint.values())
    migrated = sum(1 for t in tokens if t[4] is not None)

    all_ts = [t[2] for t in tokens if t[2]]
    span_hours = ((max(all_ts) - min(all_ts)) / 3600.0) if len(all_ts) >= 2 else 0.0

    print(
        f"کل توکن‌ها: {len(tokens)} | دارای تاریخچه: {len(snaps_by_mint)} | "
        f"اسنپ‌شات‌ها: {total_snaps} | مهاجرت: {migrated} | بازه دیتابیس: {span_hours:.1f} ساعت\n"
    )

    movers = []
    for mint, symbol, _, dev_buy, _ in tokens:
        snaps = snaps_by_mint.get(mint)
        if snaps and len(snaps) >= 2:
            start_mc = snaps[0][4]
            max_mc = max(s[4] for s in snaps)
            if start_mc > 0:
                movers.append((max_mc / start_mc, max_mc, symbol, mint[:8], dev_buy))
    movers.sort(reverse=True)
    if movers:
        print("۵ رشد برتر ثبت‌شده در کل دیتابیس:")
        for mult, max_mc, sym, short_m, dev in movers[:5]:
            print(f"  - {sym or short_m} ({short_m}...) | رشد: {mult:.2f}x | اوج MC: {max_mc:.1f} SOL | خرید Dev: {dev:.2f} SOL")
        print()

    # شبکه تست سبک و ضداورفیتینگ (۳۶ ترکیب)
    grid = product(
        [35, 45, 60],       # entry_mc (SOL)
        [0.0, 2.0, 5.0],    # min_vel_sol (ورود نقدینگی واقعی در ۳۰ ثانیه اخیر)
        [1.0, 3.0],         # max_dev_sol
        [0.35, 0.50],       # sl_pct
        [2.5],              # tp1_mult
        [0.35],             # trail_pct
        [15.0],             # target_mult
    )

    results = []
    for params in grid:
        res = run_strategy(tokens, snaps_by_mint, *params)
        if res:
            results.append((params, res))

    if not results:
        print("تعداد معاملات برای تحلیل هنوز کم است.")
        return

    results.sort(key=lambda x: x[1]["adj_pnl"], reverse=True)
    print(f"{'Params (MC,Vel,Dev,SL,TP1,Trl,Tgt)':<34} | {'Trd':>4} | {'WR%':>5} | {'PnL':>8} | {'AdjPnL':>8} | {'H1':>7} | {'H2':>7} | {'DD':>6}")
    print("-" * 96)
    for params, r in results[:10]:
        print(
            f"{str(params):<34} | {r['trades']:>4} | {r['win_rate']:>5.1f} | "
            f"{r['total_pnl']:>+8.3f} | {r['adj_pnl']:>+8.3f} | {r['h1_pnl']:>+7.3f} | {r['h2_pnl']:>+7.3f} | {r['max_dd']:>6.3f}"
        )

    best_hourly = results[0][1]["hourly"]
    active_hours = [(h, v) for h, v in best_hourly.items() if abs(v) > 1e-6]
    if active_hours:
        top_h = sorted(active_hours, key=lambda kv: kv[1], reverse=True)[:4]
        worst_h = sorted(active_hours, key=lambda kv: kv[1])[:4]
        print("\nبهترین ساعت‌های UTC:", [(f"{h:02d}:00", round(v, 3)) for h, v in top_h])
        print("بدترین ساعت‌های UTC:", [(f"{h:02d}:00", round(v, 3)) for h, v in worst_h])


if __name__ == "__main__":
    main()
