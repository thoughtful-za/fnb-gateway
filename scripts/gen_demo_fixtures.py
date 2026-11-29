#!/usr/bin/env python3
"""Generate the synthetic demo scenarios in fixtures/mock/ (deterministic; made-up data only).

    python3 scripts/gen_demo_fixtures.py

Two fake accounts, about 30 days of history relative to the replay anchor date:
step 1 is the history up to yesterday, step 2 is today plus one item for yesterday that
arrives late (so it is flagged lateArrival) and a reversal of an earlier credit.
"""
import json
import os
import random

OUT = os.path.join(os.path.dirname(__file__), "..", "fixtures", "mock")
LABEL = "SYNTHETIC MOCK FEED - sandbox only, not real bank data"
MEMBERS = ["CCM-7Q4X", "CCM-2B9K", "CCM-5HTR", "CCM-8NWD", "CCM-3MPA", "CCM-6VZE"]


class Builder:
    def __init__(self, prefix, seed):
        self.prefix, self.n, self.rng = prefix, 0, random.Random(seed)
        self.steps = {1: [], 2: []}

    def add(self, step, day, cents, cd, rem, e2e=None, entry_id=None, key=None):
        if entry_id is None:
            self.n += 1
            entry_id = f"MOCK{self.prefix}{self.n:04d}"
        e = {"key": key or f"{entry_id}-{len(self.steps[step])}", "entryId": entry_id,
             "bookingOffset": day, "valueOffset": day, "cents": cents, "cd": cd, "remittance": rem}
        if e2e:
            e["endToEndId"] = e2e
        self.steps[step].append(e)
        return e

    def order_ref(self):
        return f"CC-ORDER-{self.rng.randint(1000, 9999)}"

    def rand_cents(self, lo, hi, step=500):
        return self.rng.randrange(lo, hi, step)


def operating():
    b = Builder("OP", 20261201)
    by_day = {d: [] for d in range(-29, 0)}
    for d in by_day:
        for _ in range(b.rng.choice([1, 1, 2])):
            by_day[d].append(("order",))
        if d % 5 == 0:
            by_day[d].append(("member",))
    by_day[-25] += [("debit", 1850000, "DEMO SUPPLIER PAYMENT ACME TRADING")]
    by_day[-20] += [("debit", 4200000, "DEMO SALARIES NOV")]
    by_day[-15] += [("debit", 365000, "DEMO RENT UNIT 4")]
    by_day[-11] += [("debit", 129900, "DEMO HOSTING INVOICE 2211")]
    by_day[-6] += [("debit", 760000, "DEMO SUPPLIER PAYMENT BETA GOODS")]
    for d in (-28, -21, -14, -7):
        by_day[d] += [("fee", 6500, "#MONTHLY ACCOUNT FEE" if d == -28 else "#CARD TRANSACTION FEES")]
    by_day[-18] += [("fee", 1250, "#CASH DEPOSIT FEE")]
    for d in sorted(by_day):
        for item in by_day[d]:
            if item[0] == "order":
                ref = b.order_ref()
                b.add(1, d, b.rand_cents(15000, 250000), "CREDIT", ref, e2e=f"MOCKE2E-{ref}")
            elif item[0] == "member":
                b.add(1, d, b.rand_cents(5000, 60000), "CREDIT", b.rng.choice(MEMBERS))
            else:
                b.add(1, d, item[1], "DEBIT", item[2])
        if d == -9:
            # Two genuinely separate payments that look identical (same id, day, amount, ref).
            b.add(1, d, 45000, "CREDIT", "CC-ORDER-1234", e2e="MOCKE2E-CC-ORDER-1234", entry_id="MOCKOPDUP1", key="dup-a")
            b.add(1, d, 45000, "CREDIT", "CC-ORDER-1234", e2e="MOCKE2E-CC-ORDER-1234", entry_id="MOCKOPDUP1", key="dup-b")
            # Same day, same amount, different payers: distinct by reference.
            b.add(1, d, 20000, "CREDIT", "CC-ORDER-2001", e2e="MOCKE2E-CC-ORDER-2001")
            b.add(1, d, 20000, "CREDIT", "CC-ORDER-2002", e2e="MOCKE2E-CC-ORDER-2002")
        if d == -3:
            b.add(1, d, 129500, "CREDIT", "CC-ORDER-5150", e2e="MOCKE2E-CC-ORDER-5150", key="rev-orig")
    # Step 2: yesterday's late item first, then today.
    b.add(2, -1, 88000, "CREDIT", "CC-ORDER-7788", e2e="MOCKE2E-CC-ORDER-7788", key="late")
    b.add(2, 0, 64000, "CREDIT", "CC-ORDER-8120", e2e="MOCKE2E-CC-ORDER-8120")
    b.add(2, 0, 129500, "DEBIT", "REVERSAL CC-ORDER-5150", e2e="MOCKE2E-CC-ORDER-5150", key="rev")
    b.add(2, 0, 25000, "CREDIT", "CCM-7Q4X")
    b.add(2, 0, 450, "DEBIT", "#UNPAID ITEM FEE")
    return b, 25000000, "demo-operating", "Demo operating account: ChingChing-style order payments, supplier debits, fees, a duplicate-looking pair, a reversal and a late arrival"


def collections():
    b = Builder("CO", 20261202)
    for d in range(-29, 0):
        for _ in range(b.rng.choice([0, 1, 1])):
            b.add(1, d, b.rand_cents(5000, 80000), "CREDIT", f"{b.rng.choice(MEMBERS)} {b.rng.choice(['SUBS', 'TOPUP', 'DUES'])}")
        if d in (-22, -15, -8):
            b.add(1, d, 1500000, "DEBIT", "DEMO SWEEP TO OPERATING")
        if d in (-28, -14):
            b.add(1, d, 6500, "DEBIT", "#MONTHLY ACCOUNT FEE")
        if d == -12:
            b.add(1, d, 30000, "CREDIT", "CC-ORDER-4321", e2e="MOCKE2E-CC-ORDER-4321")
            b.add(1, d, 30000, "CREDIT", "CC-ORDER-4322", e2e="MOCKE2E-CC-ORDER-4322")
    b.add(2, 0, 35000, "CREDIT", "CCM-2B9K DUES")
    b.add(2, 0, 990, "DEBIT", "#CARD TRANSACTION FEES")
    return b, 5000000, "demo-collections", "Demo collections account: member subscriptions and top-ups, weekly sweeps, fees"


def write(b, opening, name, desc):
    steps = [{"step": s, "description": desc if s == 1 else "Today, a late item for yesterday and a reversal (if any)",
              "entries": b.steps[s]} for s in (1, 2)]
    doc = {"name": name, "label": LABEL, "openingBalanceCents": opening, "steps": steps}
    with open(os.path.join(OUT, f"{name}.json"), "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")
    bal = opening
    for s in (1, 2):
        for e in b.steps[s]:
            bal += e["cents"] if e["cd"] == "CREDIT" else -e["cents"]
            assert bal >= 0, (name, e)
    print(name, sum(len(b.steps[s]) for s in (1, 2)), "entries, closing", bal)


if __name__ == "__main__":
    write(*operating())
    write(*collections())
