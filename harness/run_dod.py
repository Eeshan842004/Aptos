"""Definition-of-Done runner (harness only): the whole P1 acceptance test in one go.

  1. generate + load the flash-sale dataset (50 SKUs, ~1,200 units)
  2. fire 5,000 concurrent shoppers at both replicas (with abandoned carts)
  3. kill -9 one replica mid-run (and optionally restart it later)
  4. replay 500 random idempotency keys, check duplicates created no orders
  5. check invariants immediately after the load
  6. wait for the recovery window, polling until reserved stock is 0
  7. check invariants again with --expect-quiescent (no leaked holds/sagas)

Native processes:
  python -m harness.run_dod --kill-cmd "scripts/local_stack.sh kill 1" --revive-cmd "scripts/local_stack.sh revive 1"
Docker Compose:
  python -m harness.run_dod --kill-cmd "docker compose kill -s SIGKILL app1" --revive-cmd "docker compose start app1"
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import subprocess
import time
from pathlib import Path

import asyncpg
import httpx

from harness import check_invariants, generate_data, load

OUT = Path(__file__).parent / "out"


async def quiescence_status(dsn: str) -> dict:
    conn = await asyncpg.connect(dsn)
    try:
        return dict(await conn.fetchrow("""
            SELECT (SELECT COALESCE(SUM(reserved),0)::int FROM stock) AS reserved,
                   (SELECT EXTRACT(EPOCH FROM now() - max(created_at))::float FROM reservations) AS s_since_last_hold,
                   (SELECT count(*)::int FROM reservations WHERE status IN ('ACTIVE','CHECKOUT')) AS open_holds,
                   (SELECT count(*)::int FROM orders WHERE status IN
                       ('PENDING_PAYMENT','PAYMENT_UNKNOWN','PAID','ALLOCATION_FAILED')) AS open_sagas"""))
    finally:
        await conn.close()


def sh(cmd: str) -> str:
    r = subprocess.run(shlex.split(cmd), capture_output=True, text=True, timeout=60)
    return (r.stdout + r.stderr).strip()


async def main_async(a) -> int:
    report: dict = {"config": vars(a)}
    data = generate_data.build(a.seed, 50, 200, 1200, a.hot_skus, a.shards)
    (OUT / "dataset.json").parent.mkdir(exist_ok=True)
    (OUT / "dataset.json").write_text(json.dumps(data, indent=1))
    await generate_data.load(a.dsn, data)
    async with httpx.AsyncClient() as http:
        await http.post(a.payment_url + "/reset")
    print(f"loaded {data['total_units']} units over {len(data['stock'])} stock rows")

    largs = load.build_parser().parse_args([
        "--urls", a.urls, "--dsn", a.dsn, "--shoppers", str(a.shoppers), "--concurrency", str(a.concurrency),
        "--seed", str(a.seed), "--replays", "500", "--dataset", str(OUT / "dataset.json")])
    t_start = time.monotonic()
    load_task = asyncio.create_task(load.run(largs))
    events = []
    if a.kill_cmd:
        await asyncio.sleep(a.kill_after)
        events.append({"t": round(time.monotonic() - t_start, 1), "event": "kill", "out": sh(a.kill_cmd)})
        print("CHAOS:", events[-1])
        if a.revive_cmd and a.revive_after > 0:
            await asyncio.sleep(a.revive_after)
            events.append({"t": round(time.monotonic() - t_start, 1), "event": "revive", "out": sh(a.revive_cmd)})
            print("CHAOS:", events[-1])
    summary = await load_task
    t_load_end = time.monotonic()
    report["load"] = summary
    report["chaos"] = events
    print(json.dumps(summary, indent=1))

    print("\n== invariants right after load (holds may still be open) ==")
    cargs = check_invariants.build_parser().parse_args(["--dsn", a.dsn, "--payment-url", a.payment_url])
    rep1 = await check_invariants.check(cargs)
    report["invariants_after_load"] = {"ok": rep1.ok, "checks": rep1.checks}

    print(f"\n== waiting for recovery window (timeout {a.recovery_timeout}s) ==")
    polls = []
    while True:
        st = await quiescence_status(a.dsn)
        elapsed = round(time.monotonic() - t_start, 1)
        polls.append({"t": elapsed, **st})
        print(f"t={elapsed:>6}s  reserved={st['reserved']:>4}  open_holds={st['open_holds']:>4}  "
              f"open_sagas={st['open_sagas']:>3}")
        if st["reserved"] == 0 and st["open_holds"] == 0 and st["open_sagas"] == 0:
            break
        if time.monotonic() - t_load_end > a.recovery_timeout:
            break
        await asyncio.sleep(a.poll_every)
    report["recovery_polls"] = polls
    kill_t = next((e["t"] for e in events if e["event"] == "kill"), 0)
    report["seconds_from_kill_to_quiescent"] = round(polls[-1]["t"] - kill_t, 1)
    # The guarantee the engine actually makes: every hold is gone within TTL + one sweep after it was
    # created. Holds created late in a long run legitimately live past "kill + 6 min".
    report["seconds_from_last_hold_created_to_quiescent"] = round(polls[-1]["s_since_last_hold"] or 0, 1)

    print("\n== final invariants (expect quiescent) ==")
    cargs = check_invariants.build_parser().parse_args(["--dsn", a.dsn, "--payment-url", a.payment_url,
                                                         "--expect-quiescent"])
    rep2 = await check_invariants.check(cargs)
    report["invariants_final"] = {"ok": rep2.ok, "checks": rep2.checks}
    ok = (rep1.ok and rep2.ok and not summary["replay_mismatches"] and not summary["concurrent_duplicate_mismatches"]
          and summary["orders_before_replay"] == summary["orders_after_replay"] and not summary["gave_up"])
    report["DOD_PASS"] = ok
    Path(a.out).write_text(json.dumps(report, indent=1, default=str))
    print(f"\nkill -> quiescent: {report['seconds_from_kill_to_quiescent']}s;  last hold created -> quiescent: "
          f"{report['seconds_from_last_hold_created_to_quiescent']}s (poll every {a.poll_every}s)")
    print("DEFINITION OF DONE:", "PASS" if ok else "FAIL", f"(report: {a.out})")
    return 0 if ok else 1


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dsn", default=os.environ.get("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/omnireserve"))
    p.add_argument("--urls", default=os.environ.get("TARGET_URLS", "http://127.0.0.1:8001,http://127.0.0.1:8002"))
    p.add_argument("--payment-url", default=os.environ.get("PAYMENT_URL", "http://127.0.0.1:9000"))
    p.add_argument("--shoppers", type=int, default=5000)
    p.add_argument("--concurrency", type=int, default=400)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--hot-skus", type=int, default=0)
    p.add_argument("--shards", type=int, default=1)
    p.add_argument("--kill-cmd", default=None)
    p.add_argument("--kill-after", type=float, default=8)
    p.add_argument("--revive-cmd", default=None)
    p.add_argument("--revive-after", type=float, default=30)
    p.add_argument("--recovery-timeout", type=float, default=420)
    p.add_argument("--poll-every", type=float, default=5)
    p.add_argument("--out", default=str(OUT / "dod_report.json"))
    raise SystemExit(asyncio.run(main_async(p.parse_args())))


if __name__ == "__main__":
    main()
