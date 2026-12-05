"""Deterministic master data: dealers, parts catalog (with daily price changes),
customers and vehicles.

Everything is a pure function of (seed, scale, business day), so generating the
same day twice gives the same data, and the dealer files and the workshop
database agree on customer ids.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from zoneinfo import ZoneInfo

from faker import Faker

WIB = ZoneInfo("Asia/Jakarta")

PART_CATEGORIES = {
    "ENGINE": ["Oil Filter", "Air Filter", "Spark Plug", "Timing Belt", "Gasket Set", "Water Pump"],
    "BRAKE": ["Brake Pad Front", "Brake Pad Rear", "Brake Disc", "Brake Fluid 1L", "Brake Caliper"],
    "ELECTRICAL": ["Battery 45Ah", "Headlamp Bulb", "Alternator", "Starter Motor", "Fuse Kit"],
    "SUSPENSION": ["Shock Absorber", "Coil Spring", "Ball Joint", "Tie Rod End", "Stabilizer Link"],
    "BODY": ["Wiper Blade", "Side Mirror", "Door Handle", "Bumper Clip Set", "Mud Guard"],
    "FLUID": ["Engine Oil 4L", "Coolant 1L", "ATF 1L", "Power Steering Fluid"],
}
VEHICLE_MODELS = ["Hatchback 1.2", "Sedan 1.5", "MPV 1.5", "SUV 2.0", "Pickup 2.4", "LCGC 1.0"]
PLATE_PREFIX = {"Jakarta": "B", "Surabaya": "L", "Bandung": "D", "Medan": "BK", "Denpasar": "DK"}
VIN_CHARS = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"  # no I, O, Q

# Static price list used by the *workshop system* (OLTP) to bill parts in IDR.
# The warehouse converts catalog prices with real FX rates instead.
WORKSHOP_IDR_PER = {"JPY": 110.0, "USD": 16500.0}


def rng_for(*parts: object) -> random.Random:
    """Independent, reproducible random stream for a given key."""
    return random.Random("|".join(str(p) for p in parts))


def wib(day: date, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime.combine(day, time(hour, minute, second), tzinfo=WIB)


# --------------------------------------------------------------------------- dealers
def dealers(dealer_srcs: list[dict]) -> list[dict]:
    return [
        {
            "dealer_code": s["dealer"]["code"],
            "dealer_name": s["dealer"]["name"],
            "city": s["dealer"]["city"],
            "province": s["dealer"]["province"],
            "opened_on": s["dealer"]["opened_on"],
        }
        for s in dealer_srcs
    ]


# --------------------------------------------------------------------------- parts
@dataclass(frozen=True)
class Part:
    part_no: str
    part_name: str
    category: str
    currency: str
    base_price: float


@lru_cache(maxsize=8)
def base_parts(seed: int, scale: float) -> tuple[Part, ...]:
    rng = rng_for(seed, "parts")
    n = max(20, int(150 * scale))
    parts = []
    for i in range(1, n + 1):
        category = rng.choice(sorted(PART_CATEGORIES))
        name = rng.choice(PART_CATEGORIES[category])
        currency = "JPY" if rng.random() < 0.6 else "USD"
        price = round(rng.uniform(500, 60000), -1) if currency == "JPY" else round(rng.uniform(5, 450), 2)
        parts.append(Part(f"PRT-{10000 + i}", f"{name} Type {chr(65 + i % 6)}", category, currency, price))
    return tuple(parts)


def parts_catalog(seed: int, scale: float, start: date, day: date) -> list[dict]:
    """Catalog as of `day`. Each day ~3 % of parts change price by +/-2-8 %."""
    parts = base_parts(seed, scale)
    price = {p.part_no: p.base_price for p in parts}
    effective = {p.part_no: start for p in parts}
    d = start
    while d < day:
        d += timedelta(days=1)
        rng = rng_for(seed, "price-change", d)
        for p in parts:
            if rng.random() < 0.03:
                factor = 1 + rng.choice([-1, 1]) * rng.uniform(0.02, 0.08)
                new = price[p.part_no] * factor
                price[p.part_no] = round(new, -1) if p.currency == "JPY" else round(new, 2)
                effective[p.part_no] = d
    return [
        {
            "part_no": p.part_no,
            "part_name": p.part_name,
            "category": p.category,
            "currency": p.currency,
            "unit_price": price[p.part_no],
            "effective_date": effective[p.part_no].isoformat(),
        }
        for p in parts
    ]


# --------------------------------------------------------------------------- customers
@dataclass
class Customer:
    customer_id: int
    full_name: str
    phone: str
    email: str
    city: str
    created_at: datetime
    vehicles: list[dict] = field(default_factory=list)


def _initial_count(scale: float) -> int:
    return max(50, int(300 * scale))


def _daily_new(scale: float) -> int:
    return max(3, int(15 * scale))


def _make_customer(seed: int, cid: int, created_at: datetime, cities: list[str]) -> Customer:
    fake = Faker("id_ID")
    fake.seed_instance(f"{seed}-cust-{cid}")
    rng = rng_for(seed, "cust", cid)
    first, last = fake.first_name(), fake.last_name()
    city = rng.choice(cities)
    user = f"{first}.{last}".lower().replace(" ", "")
    cust = Customer(
        customer_id=cid,
        full_name=f"{first} {last}",
        phone=f"+62 8{rng.randint(11, 59)}-{rng.randint(1000, 9999)}-{rng.randint(1000, 9999)}",
        email=f"{user}{cid}@example.co.id",
        city=city,
        created_at=created_at,
    )
    for v in range(1 if rng.random() < 0.85 else 2):
        vin = "".join(rng.choice(VIN_CHARS) for _ in range(17))
        cust.vehicles.append(
            {
                "vehicle_id": cid * 10 + v,
                "vin": vin,
                "customer_id": cid,
                "make": "GENERIC",
                "model": rng.choice(VEHICLE_MODELS),
                "model_year": rng.randint(2012, 2026),
                "plate_no": f"{PLATE_PREFIX.get(city, 'B')} {rng.randint(1000, 9999)} "
                f"{''.join(rng.choice('ABCDEFGHJKLMNPRSTUVWXYZ') for _ in range(3))}",
                "created_at": created_at,
            }
        )
    return cust


def customers_created_on(seed: int, scale: float, start: date, day: date, cities: list[str]) -> list[Customer]:
    """Customers whose created_at falls on `day` (the day before `start` holds the initial pool)."""
    if day < start - timedelta(days=1):
        return []
    if day == start - timedelta(days=1):
        ids = range(1, _initial_count(scale) + 1)
    else:
        offset = (day - start).days
        first = _initial_count(scale) + offset * _daily_new(scale) + 1
        ids = range(first, first + _daily_new(scale))
    out = []
    for cid in ids:
        rng = rng_for(seed, "cust-time", cid)
        if day == start - timedelta(days=1):
            created = wib(day, 0, 0) - timedelta(days=rng.randint(1, 180), minutes=rng.randint(0, 1439))
        else:
            created = wib(day, rng.randint(8, 19), rng.randint(0, 59), rng.randint(0, 59))
        out.append(_make_customer(seed, cid, created, cities))
    return out


def customer_ids_up_to(scale: float, start: date, day: date) -> range:
    """All customer ids that exist by the end of `day`."""
    last = _initial_count(scale) + max(0, (day - start).days + 1) * _daily_new(scale)
    return range(1, last + 1)
