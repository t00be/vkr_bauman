"""Generate the synthetic POS dataset directly in retail_source. Existing receipts are preserved."""
from datetime import datetime, timedelta
from hashlib import md5
from os import environ
from random import Random

import psycopg2
from psycopg2.extras import Json, execute_values

PRICES = [179, 89, 499, 299, 119, 159, 479, 2390, 899, 399, 379, 259]
STORES = ["M01", "M02", "T01", "T02", "R01", "R02"]
RECEIPTS = 5000
CUSTOMERS = 900
CHANNELS = ["counter", "counter", "counter", "kiosk", "mobile_app", "delivery_app"]


class ReceiptRandom:
    """Retain the deterministic sequence of the original pilot dataset."""

    def __init__(self):
        self.state = 16375

    def draw(self):
        self.state = (1664525 * self.state + 1013904223) % 2**32
        return self.state / 2**32

    def pick(self, values, weights):
        mark = self.draw() * sum(weights)
        for value, weight in zip(values, weights):
            mark -= weight
            if mark < 0:
                return value
        return values[-1]


def receipts():
    rng = ReceiptRandom()
    baskets = Random(77201)
    customers = [(f"L-{i+100}",
                  rng.pick(["CARD", "SBP", "CASH"], [70, 17, 13]),
                  int(rng.draw() * 3)) for i in range(CUSTOMERS - 2)]
    frequency = [8 if i < 45 else 3 if i < 140 else 1 for i in range(len(customers))]
    days = [datetime(2026, 8, 24) + timedelta(days=i) for i in range(90)]
    times = []
    for _ in range(RECEIPTS):
        day = rng.pick(days, [1.35 if d.weekday() >= 5 else 1 for d in days])
        hour = rng.pick(range(9, 21), [2, 3, 4, 7, 8, 6, 7, 8, 10, 12, 8, 4])
        times.append(day.replace(hour=hour, minute=int(rng.draw() * 60), second=int(rng.draw() * 60)))
    for i, time in enumerate(sorted(times)):
        customer, preference, category = rng.pick(customers, frequency)
        product = rng.pick(range(12), [(3 if j // 4 == category else 1) * (.18 if j == 7 else 1) for j in range(12)])
        units = rng.pick([1, 2, 3, 4], [79, 15, 5, 1])
        base = PRICES[product] * units
        method = preference if rng.draw() < .8 else rng.pick(["CARD", "SBP", "CASH"], [74, 14, 12])
        extra = None
        part = 0
        if rng.draw() < (.09 if base > 600 else .04):
            extra = rng.pick(["BONUS", "CASH", "SBP"], [72, 19, 9]) if method == "CARD" else "CARD"
            if extra == "BONUS":
                part = max(1, int(base * .1 * rng.draw()))
            else:
                part = min(base - 1, max(10, int(base * (.1 + .35 * rng.draw()) / 10 + .5) * 10))
        items = [dict(sku=f"ST-{100+product}", units=units, price_kopecks=100 * PRICES[product])]
        count = baskets.choices([1, 2, 3, 4, 5, 6], [47, 30, 14, 6, 2, 1])[0]
        pool = [j for j in range(12) if j != product]
        for _ in range(count - 1):
            j = baskets.choices(pool, [3 if k // 4 == product // 4 else .25 if k == 7 else 1 for k in pool])[0]
            pool.remove(j)
            items.append(dict(sku=f"ST-{j+100}",
                              units=baskets.choices([1, 2, 3], [82, 15, 3])[0],
                              price_kopecks=100 * PRICES[j]))
        total = sum(item["units"] * item["price_kopecks"] for item in items)
        discount = int(total * .1 / 100 + .5) * 100 if rng.draw() < .07 else 0
        payable = total - discount
        tenders = [dict(method=method, kopecks=payable - 100 * part)]
        if extra:
            tenders.append(dict(method=extra, kopecks=100 * part))
        channel = rng.pick(CHANNELS, [1, 1, 1, 1, 1, 1])
        order_type = ("delivery" if channel == "delivery_app"
                      else "dine_in" if time.hour < 16 else "takeaway")
        prep = (300 + int(rng.draw() * 900)) if order_type == "delivery" else (
            (120 + int(rng.draw() * 420)) if order_type == "dine_in" else None)
        loyalty = int(payable * .05 / 100 + .5) * 100 if rng.draw() < .2 else 0
        yield dict(number=f"K01-{10000+i}",
                   time=time,
                   customer=customer,
                   items=items,
                   tenders=tenders,
                   status="completed",
                   fiscal=20001 + i,
                   channel=channel,
                   order_type=order_type,
                   discount=discount,
                   loyalty=loyalty,
                   prep=prep)

    for i, (number,
            amount,
            method,
            status) in enumerate([("K01-1001", 150, "CARD", "completed"),
                                  ("K01-2001", 250, "UNLISTED", "completed"),
                                  *[(f"VOID-{n}", 179, "CARD", "cancelled") for n in range(1, 9)]]):
        yield dict(number=number,
                   time=datetime(2026, 8, 23, 12, i),
                   customer="L-1",
                   items=[dict(sku="ST-10", units=1, price_kopecks=amount * 100)],
                   tenders=[dict(method=method, kopecks=amount * 100)],
                   status=status,
                   fiscal=50001 + i,
                   channel="counter",
                   order_type="takeaway",
                   discount=0,
                   loyalty=0,
                   prep=None)


def dirty_receipts():
    """Receipts with fixed defects for the data quality demo."""
    defects = [(3001, None, 60), (3002, None, 90), (3003, "telegram_bot", 45),
               (3004, "counter", 47), (3005, "kiosk", 32)]
    for number, channel, delay_minutes in defects:
        time = datetime(2026, 11, 20, 13, number - 3000)
        yield dict(number=f"K01-{number}",
                   time=time,
                   customer="L-101",
                   items=[dict(sku="ST-100", units=1, price_kopecks=35900)],
                   tenders=[dict(method="CARD", kopecks=35900)],
                   status="completed",
                   fiscal=60001 + number - 3001,
                   channel=channel,
                   order_type="dine_in",
                   discount=0,
                   loyalty=0,
                   prep=240,
                   delay=delay_minutes)


def pos_rows(customers, cashiers):
    for receipt in list(receipts()) + list(dirty_receipts()):
        number, time = receipt["number"], receipt["time"]
        index = md5(receipt["customer"].encode()).digest()[0] % len(STORES)
        if md5(number.encode()).digest()[0] < 32:
            index ^= 1
        store = STORES[index]
        shift = 1 + 2 * (time - datetime(2026, 8, 1)).days + int(time.hour >= 16)
        register = f"{store}-R{1+receipt['fiscal']%2}"
        cashier = f"{store}-C{1+(shift+receipt['fiscal']%2)%4}"
        if receipt.get("delay"):
            delay = timedelta(minutes=receipt["delay"])
        else:
            delay = timedelta(seconds=5 + (receipt["fiscal"] - 20000) % 110)
        sync = (time + delay).isoformat() + "+03:00"
        store_id, cashier_id = cashiers[cashier]
        yield (number,
               time,
               customers[receipt["customer"]],
               Json(receipt["items"]),
               Json(receipt["tenders"]),
               store_id,
               register,
               cashier_id,
               shift,
               receipt["fiscal"],
               receipt["status"],
               "4.8" if time < datetime(2026, 10, 1) else "4.9",
               sync,
               receipt["channel"],
               receipt["order_type"],
               "RUB",
               f"{register}-T{1+receipt['fiscal']%2}",
               receipt["discount"],
               receipt["loyalty"],
               receipt["prep"])


def ensure_customers(cursor):
    cursor.execute("""INSERT INTO source.customers (name, city, loyalty_tier, loyalty_points,
                                                    registered_at, is_active)
                      SELECT 'Гость ' || lpad((900 + n)::text, 4, '0'),
                             (ARRAY['Москва', 'Тула', 'Рязань'])[1 + n % 3],
                             CASE WHEN n % 10 = 0 THEN 'Platinum' WHEN n % 4 = 0 THEN 'Gold'
                                  ELSE 'Silver' END,
                             100 * (n % 37),
                             DATE '2023-02-01' + (n * 7) % 900,
                             n % 11 <> 0
                      FROM generate_series(1, 620) AS n
                      WHERE NOT EXISTS (SELECT 1 FROM source.customers c
                                        WHERE c.name = 'Гость ' || lpad((900 + n)::text, 4, '0'))""")


if __name__ == "__main__":
    with psycopg2.connect(host="postgres",
                          dbname=environ.get("SOURCE_DB", "retail_source"),
                          user="postgres") as connection:
        with connection.cursor() as cursor:
            ensure_customers(cursor)
            cursor.execute("SELECT cashier_code,store_id,cashier_id FROM source.cashiers")
            assignments = {code: (store_id, cashier_id) for code, store_id, cashier_id in cursor.fetchall()}
            cursor.execute("SELECT loyalty_code,customer_id FROM source.customers")
            rows = list(pos_rows(dict(cursor.fetchall()), assignments))
            execute_values(cursor,
                           """INSERT INTO source.pos_receipts
                (receipt_no,local_time,customer_id,basket,tenders,store_id,register_no,cashier_id,
                 shift_no,fiscal_document_no,receipt_status,pos_version,synchronized_at,
                 sales_channel,order_type,currency,terminal_code,discount_kopecks,
                 loyalty_accrual_kopecks,prep_seconds)
                VALUES %s ON CONFLICT (receipt_no) DO NOTHING""",
                           rows)
            print(f"receipts in source: {len(rows)}")
