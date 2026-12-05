"""Simulate one business day in the workshop (bengkel) Postgres database.

Per day: new customers + vehicles, a few customer contact changes (feeds SCD2
later), new work orders per dealer with labor/part lines, and status changes of
open work orders (OPEN -> IN_PROGRESS -> DONE / CANCELLED). Every change bumps
updated_at, which dlt uses as its incremental cursor.

Idempotent: a day recorded in workshop.sim_runs is skipped. Days must be
simulated in order (an earlier day after a later one is refused).
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from generator import master
from generator.config import dealer_sources, load_config, start_date

SCHEMA_SQL = Path(__file__).resolve().parents[1] / "oltp" / "schema.sql"
LABOR_JOBS = ["Periodic service 10.000 km", "Brake inspection", "Engine tune-up", "AC service",
              "Wheel alignment", "Battery check", "Suspension check", "Oil change"]


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL.read_text())
    conn.commit()


def _insert_customers(cur, customers: list[master.Customer]) -> int:
    for c in customers:
        cur.execute(
            "INSERT INTO workshop.customers VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (c.customer_id, c.full_name, c.phone, c.email, c.city, c.created_at, c.created_at),
        )
        for v in c.vehicles:
            cur.execute(
                "INSERT INTO workshop.vehicles VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (v["vehicle_id"], v["vin"], v["customer_id"], v["make"], v["model"], v["model_year"],
                 v["plate_no"], v["created_at"], v["created_at"]),
            )
    return len(customers)


def simulate_day(conn, day: date, cfg: dict | None = None) -> dict[str, Any]:
    cfg = cfg or load_config()
    seed, scale = cfg["business"]["seed"], cfg["business"]["scale"]
    start = start_date(cfg)
    if day < start:
        raise ValueError(f"{day} is before start_date {start}")
    ensure_schema(conn)
    cities = [s["dealer"]["city"] for s in dealer_sources(cfg)]
    rng = master.rng_for(seed, "oltp", day)
    summary: dict[str, Any] = {"business_date": day.isoformat()}

    with conn.cursor() as cur:
        cur.execute("SELECT business_date FROM workshop.sim_runs WHERE business_date >= %s ORDER BY 1", (day,))
        done = [r[0] for r in cur.fetchall()]
        if day in done:
            return {**summary, "skipped": True, "reason": "already simulated"}
        if done:
            raise ValueError(f"Cannot simulate {day}: later day(s) {done} already simulated")

        # Initial customer pool (created before the first business day).
        cur.execute("SELECT count(*) FROM workshop.customers")
        if cur.fetchone()[0] == 0:
            pool = master.customers_created_on(seed, scale, start, start - timedelta(days=1), cities)
            summary["initial_customers"] = _insert_customers(cur, pool)
        summary["new_customers"] = _insert_customers(
            cur, master.customers_created_on(seed, scale, start, day, cities))

        # ~2 % of existing customers change phone or e-mail (SCD2 material).
        cur.execute("SELECT customer_id FROM workshop.customers WHERE created_at < %s ORDER BY 1",
                    (master.wib(day, 0, 0),))
        existing = [r[0] for r in cur.fetchall()]
        changed = rng.sample(existing, k=max(1, int(len(existing) * 0.02)))
        for cid in changed:
            ts = master.wib(day, rng.randint(8, 18), rng.randint(0, 59))
            if rng.random() < 0.5:
                cur.execute("UPDATE workshop.customers SET phone=%s, updated_at=%s WHERE customer_id=%s",
                            (f"+62 8{rng.randint(11, 59)}-{rng.randint(1000, 9999)}-{rng.randint(1000, 9999)}",
                             ts, cid))
            else:
                cur.execute("UPDATE workshop.customers SET email=%s, updated_at=%s WHERE customer_id=%s",
                            (f"cust{cid}.{day:%m%d}@example.co.id", ts, cid))
        summary["customer_updates"] = len(changed)

        # Status changes of work orders opened on earlier days.
        cur.execute("SELECT work_order_id, status FROM workshop.service_work_orders "
                    "WHERE status IN ('OPEN','IN_PROGRESS') AND opened_at < %s ORDER BY 1",
                    (master.wib(day, 0, 0),))
        transitions = {"to_in_progress": 0, "to_done": 0, "to_cancelled": 0, "extra_lines": 0}
        catalog = master.parts_catalog(seed, scale, start, day)
        for wo_id, status in cur.fetchall():
            ts = master.wib(day, rng.randint(8, 18), rng.randint(0, 59))
            r = rng.random()
            if status == "OPEN" and r < 0.6:
                cur.execute("UPDATE workshop.service_work_orders SET status='IN_PROGRESS', updated_at=%s "
                            "WHERE work_order_id=%s", (ts, wo_id))
                transitions["to_in_progress"] += 1
                if rng.random() < 0.4:  # mechanic finds an extra part to replace
                    _add_part_line(cur, rng, wo_id, catalog, ts)
                    transitions["extra_lines"] += 1
            elif status == "IN_PROGRESS" and r < 0.55:
                cur.execute("UPDATE workshop.service_work_orders SET status='DONE', closed_at=%s, "
                            "updated_at=%s WHERE work_order_id=%s", (ts, ts, wo_id))
                transitions["to_done"] += 1
            elif r > 0.95:
                cur.execute("UPDATE workshop.service_work_orders SET status='CANCELLED', closed_at=%s, "
                            "updated_at=%s WHERE work_order_id=%s", (ts, ts, wo_id))
                transitions["to_cancelled"] += 1
        summary.update(transitions)

        # New work orders per dealer.
        cur.execute("SELECT vehicle_id, customer_id FROM workshop.vehicles ORDER BY 1")
        vehicles = cur.fetchall()
        new_wo = 0
        for src in dealer_sources(cfg):
            code = src["dealer"]["code"]
            for n in range(1, max(2, int(8 * scale)) + 1):
                vehicle_id, customer_id = rng.choice(vehicles)
                ts = master.wib(day, rng.randint(7, 16), rng.randint(0, 59))
                cur.execute(
                    "INSERT INTO workshop.service_work_orders (wo_number, dealer_code, vehicle_id, customer_id,"
                    " status, mileage_km, opened_at, created_at, updated_at)"
                    " VALUES (%s,%s,%s,%s,'OPEN',%s,%s,%s,%s) RETURNING work_order_id",
                    (f"WO-{code}-{day:%Y%m%d}-{n:03d}", code, vehicle_id, customer_id,
                     rng.randint(5_000, 180_000), ts, ts, ts),
                )
                wo_id = cur.fetchone()[0]
                cur.execute(
                    "INSERT INTO workshop.service_lines (work_order_id, line_type, part_no, description, qty,"
                    " unit_price_idr, created_at, updated_at) VALUES (%s,'LABOR',NULL,%s,1,%s,%s,%s)",
                    (wo_id, rng.choice(LABOR_JOBS), rng.choice([150_000, 250_000, 350_000, 500_000, 750_000]),
                     ts, ts),
                )
                for _ in range(rng.randint(0, 3)):
                    _add_part_line(cur, rng, wo_id, catalog, ts)
                new_wo += 1
        summary["new_work_orders"] = new_wo

        cur.execute("INSERT INTO workshop.sim_runs (business_date, summary) VALUES (%s, %s)",
                    (day, json.dumps(summary)))
    conn.commit()
    return summary


def _add_part_line(cur, rng, wo_id: int, catalog: list[dict], ts) -> None:
    part = rng.choice(catalog)
    price_idr = round(part["unit_price"] * master.WORKSHOP_IDR_PER[part["currency"]], -2)
    cur.execute(
        "INSERT INTO workshop.service_lines (work_order_id, line_type, part_no, description, qty,"
        " unit_price_idr, created_at, updated_at) VALUES (%s,'PART',%s,%s,%s,%s,%s,%s)",
        (wo_id, part["part_no"], part["part_name"], rng.randint(1, 4), price_idr, ts, ts),
    )
