# Databricks notebook source

"""
PAYGO synthetic data generator
==============================

Creates fake but realistic pay-as-you-go (PAYGO) data shaped like a real
contracts API and a payments API, as daily landing files. Nothing here is real:
names, phone numbers and amounts are all randomly generated.

WHERE IT WRITES (default)
    /Volumes/workspace/paygo/landing

ONE-TIME SETUP IN DATABRICKS FREE EDITION (run in a SQL cell first)
    CREATE SCHEMA IF NOT EXISTS workspace.paygo;
    CREATE VOLUME IF NOT EXISTS workspace.paygo.landing;

HOW TO RUN
    Paste this whole file into a notebook cell and run it.
    (Locally: python paygo_generator.py, with PAYGO_OUTPUT_DIR set to a folder.)

OUTPUT LAYOUT (one folder per API, one sub-folder per landing day)
    landing/
      reference/branches.json            static: branches and their organisation
      reference/products.json            static: product catalogue
      reference/pricing_plans.json       static: deposit, daily rate, term per plan
      reference/product_categories.csv   the "org mapping list": product -> category
      clients/dt=YYYY-MM-DD/clients.jsonl      new clients created that day
      agents/dt=YYYY-MM-DD/agents.jsonl        FULL agent list as of that day
      contracts/dt=YYYY-MM-DD/contracts.jsonl  every contract that CHANGED that day,
                                               as it stood at end of day
      payments/dt=YYYY-MM-DD/payments.jsonl    payments that LANDED that day

RE-RUNNING
    Each run wipes and rewrites the output folder, so re-running is safe
    (idempotent). The same SEED always gives the same data.

MESSY-DATA SWITCHES
    All off by default (clean data for Phase 2). Turn them on in later phases.
    They use their own random generator, so switching them on does not change
    the clean "base" data (same clients, contracts, amounts).
"""

import csv
import json
import math
import os
import random
import shutil
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

# =============================================================================
# CONFIGURATION
# =============================================================================

SEED = 42                      # same seed -> same data every run
OUTPUT_DIR = os.environ.get("PAYGO_OUTPUT_DIR", "/Volumes/paygo/landing/api_dumps")

START_DATE = date(2025, 1, 1)  # first day of simulated business
END_DATE = date(2025, 12, 31)  # last day of simulated business

N_CONTRACTS = 2000             # contracts entered over the year
N_AGENTS = 60                  # sales agents, spread across branches
REPEAT_CLIENT_RATE = 0.10      # share of contracts taken by an existing client

# ---- Messy-data switches (0 = off). Suggested values in comments. ----------
AGENT_MOVE_RATE = 0.0          # share of agents who change branch once (SCD2). Try 0.25
LATE_PAYMENT_RATE = 0.0        # share of payments landing 1-5 days late. Try 0.05
DUPLICATE_PAYMENT_RATE = 0.0   # share of payments sent twice by the API. Try 0.01
UNMAPPED_PRODUCTS = 0          # products left out of the category CSV. Try 2
PLACEHOLDER_DOB_RATE = 0.0     # share of clients with DOB 1970-01-01. Try 0.03

# Marker file: lets the script prove a folder is its own before wiping it
MARKER = "_GENERATED_BY_PAYGO_GENERATOR"

# =============================================================================
# STATIC REFERENCE DATA (fictional)
# =============================================================================

ORGANISATIONS = {"ORG01": "Sunrise Energy", "ORG02": "Mwanga Solar"}

# (branch_id, town, organisation_id)
BRANCHES = [
    ("BR01", "Nairobi", "ORG01"), ("BR02", "Thika", "ORG01"),
    ("BR03", "Machakos", "ORG01"), ("BR04", "Nakuru", "ORG01"),
    ("BR05", "Mombasa", "ORG02"), ("BR06", "Kisumu", "ORG02"),
    ("BR07", "Eldoret", "ORG02"), ("BR08", "Nyeri", "ORG02"),
]

# (product_id, name, category, cash_price_kes)
PRODUCTS = [
    ("P001", "Solar Home System 50W", "Solar", 15000),
    ("P002", "Solar Home System 100W", "Solar", 25000),
    ("P003", "Solar Home System 200W", "Solar", 45000),
    ("P004", "Solar Lantern", "Solar", 2500),
    ("P005", "24-inch Solar TV", "Appliances", 30000),
    ("P006", "32-inch Solar TV", "Appliances", 42000),
    ("P007", "Solar Radio", "Appliances", 4000),
    ("P008", "DC Fridge", "Appliances", 60000),
    ("P009", "Smartphone A10", "Phones", 12000),
    ("P010", "Smartphone A20", "Phones", 20000),
    ("P011", "Clean Cookstove", "Clean Cooking", 5000),
    ("P012", "LPG Starter Kit", "Clean Cooking", 8000),
]

FIRST_NAMES = ["Amina", "Brian", "Caroline", "David", "Esther", "Faith", "George",
               "Grace", "Hassan", "Irene", "James", "Joyce", "Kevin", "Lucy", "Mary",
               "Moses", "Njeri", "Otieno", "Peter", "Purity", "Samuel", "Sharon",
               "Tom", "Wanjiru", "Zawadi"]
LAST_NAMES = ["Achieng", "Wambui", "Kamau", "Mwangi", "Odhiambo", "Njoroge",
              "Kiplagat", "Chebet", "Mutua", "Wekesa", "Barasa", "Omondi", "Kariuki",
              "Ali", "Nyambura", "Maina", "Juma", "Korir", "Atieno", "Mbugua"]

# Two random generators:
#   rng      -> the clean "base" data
#   rng_mess -> only the messy-data switches, so they never shift the base data
rng = random.Random(SEED)
rng_mess = random.Random(SEED + 1)


# =============================================================================
# HELPERS
# =============================================================================

def rand_time(d, start_hour=7, end_hour=20):
    """A random datetime on day d, during working hours."""
    return datetime(d.year, d.month, d.day,
                    rng.randint(start_hour, end_hour), rng.randint(0, 59), rng.randint(0, 59))


def round_to_10(x):
    """Payments are usually round numbers."""
    return int(round(x / 10.0) * 10)


def iso(value):
    """JSON-friendly dates and datetimes (None stays None)."""
    return value.isoformat() if value is not None else None


def write_jsonl(path, rows):
    """Write a list of dicts as JSON Lines: one JSON object per line."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


def prepare_output_dir(out):
    """Empty the output folder, but only if this script created it."""
    out.mkdir(parents=True, exist_ok=True)
    children = list(out.iterdir())
    if children and not (out / MARKER).exists():
        raise SystemExit(f"{out} is not empty and was not created by this script. "
                         "Choose an empty folder or volume.")
    for child in children:  # delete contents, keep the folder (it may be a volume root)
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()
    (out / MARKER).write_text("Created by paygo_generator.py; safe to delete.\n")


# =============================================================================
# 1. REFERENCE DATA: branches, products, pricing plans
# =============================================================================

branches = [{"branchId": b, "branchName": town, "organisationId": org,
             "organisationName": ORGANISATIONS[org]} for b, town, org in BRANCHES]
branch_org = {b["branchId"]: b["organisationId"] for b in branches}
supervisor_of_branch = {b["branchId"]: f"SUP{b['branchId'][2:]}" for b in branches}

products = [{"productId": p, "productName": n, "cashPrice": price}
            for p, n, _cat, price in PRODUCTS]

# Each product gets two pricing plans: a shorter and a longer term.
pricing_plans = []
for p_id, _name, _cat, price in PRODUCTS:
    terms = [(180, 1.25), (365, 1.40)] if price < 10000 else [(365, 1.30), (540, 1.45)]
    for term_days, markup in terms:
        deposit = int(round(price * 0.10, -2))
        daily_rate = math.ceil((price * markup - deposit) / term_days)
        pricing_plans.append({
            "pricingPlanId": f"{p_id}-{term_days}D",
            "productId": p_id,
            "planName": f"{term_days}-day plan",
            "deposit": deposit,
            "dailyRate": daily_rate,
            "termDays": term_days,
            "totalCost": deposit + daily_rate * term_days,
        })

# =============================================================================
# 2. AGENTS (and optional branch moves for SCD2 practice)
# =============================================================================

agents = []
for i in range(1, N_AGENTS + 1):
    agents.append({
        "agentId": f"AG{i:03d}",
        "agentName": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
        "hireDate": START_DATE - timedelta(days=rng.randint(30, 1500)),
        "homeBranch": BRANCHES[(i - 1) % len(BRANCHES)][0],  # spread evenly
    })

# branch_history[agent_id] = [(from_date, branch_id), ...] in date order
branch_history = {}
for a in agents:
    history = [(date.min, a["homeBranch"])]
    if rng_mess.random() < AGENT_MOVE_RATE:
        move_date = START_DATE + timedelta(days=rng_mess.randint(60, 300))
        new_branch = rng_mess.choice([b for b, _, _ in BRANCHES if b != a["homeBranch"]])
        history.append((move_date, new_branch))
    branch_history[a["agentId"]] = history


def agent_branch_on(agent_id, d):
    """The branch an agent belonged to on day d."""
    branch = None
    for from_date, b in branch_history[agent_id]:
        if from_date <= d:
            branch = b
    return branch


# =============================================================================
# 3. CONTRACTS, CLIENTS AND PAYMENTS (the lifecycle simulation)
# =============================================================================

total_days = (END_DATE - START_DATE).days
entry_dates = sorted(START_DATE + timedelta(days=rng.randint(0, total_days - 30))
                     for _ in range(N_CONTRACTS))

clients = []              # every client ever created
client_landing = {}       # client_id -> day the client first appears in the API
contract_events = []      # (contract_number, event_datetime, {field: new_value})
payments = []             # payment records (before landing-day assignment)

for n, entry_date in enumerate(entry_dates, start=1):
    contract_number = f"CN{n:06d}"
    agent = rng.choice(agents)
    plan = rng.choice(pricing_plans)
    payer = rng.choices(["good", "average", "poor"], weights=[0.5, 0.35, 0.15])[0]

    # Branch, supervisor and organisation come from the agent's branch on entry day
    branch_id = agent_branch_on(agent["agentId"], entry_date)

    # ---- Client: new, or an existing client buying again ----
    reuse = clients and rng.random() < REPEAT_CLIENT_RATE
    reuse_pick = rng.choice(clients) if clients else None
    dob = date(rng.randint(1960, 2004), rng.randint(1, 12), rng.randint(1, 28))
    gender = rng.choice(["F", "M"])
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    phone = "+2547" + "".join(str(rng.randint(0, 9)) for _ in range(8))
    if reuse:
        client = reuse_pick
    else:
        if rng_mess.random() < PLACEHOLDER_DOB_RATE:
            dob = date(1970, 1, 1)  # the classic "unknown" placeholder
        client = {
            "clientId": f"CL{len(clients) + 1:05d}",
            "firstName": first, "lastName": last, "gender": gender,
            "dateOfBirth": iso(dob), "phoneNumber": phone,
            "town": dict((b, t) for b, t, _ in BRANCHES)[branch_id],
            "createdAt": iso(rand_time(entry_date)),
        }
        clients.append(client)
        client_landing[client["clientId"]] = entry_date

    # ---- Contract header: values fixed at entry ----
    header = {
        "contractNumber": contract_number,
        "clientId": client["clientId"],
        "productId": plan["productId"],
        "pricingPlanId": plan["pricingPlanId"],
        "agentId": agent["agentId"],
        "supervisorId": supervisor_of_branch[branch_id],
        "branchId": branch_id,
        "organisationId": branch_org[branch_id],
        "totalCost": plan["totalCost"],
    }

    # Event times only move forward within a contract, so the lifecycle stays in order
    clock = {"last": datetime.min}

    def next_time(d):
        t = max(rand_time(d), clock["last"] + timedelta(seconds=1))
        clock["last"] = t
        return t

    def event(when, **changes):
        contract_events.append((contract_number, when, changes))

    event(next_time(entry_date), **header, entryDate=iso(entry_date), status="ENTERED")

    # ---- Credit decision ----
    decision_date = entry_date + timedelta(days=rng.randint(0, 3))
    approved = rng.random() < 0.85
    signs = rng.random() < 0.95
    signing_date = decision_date + timedelta(days=rng.randint(0, 5))
    install_date = signing_date + timedelta(days=rng.randint(1, 10))

    event(next_time(decision_date), creditDecisionDate=iso(decision_date),
          creditDecision="APPROVED" if approved else "REJECTED",
          status="APPROVED" if approved else "REJECTED")
    if not approved:
        continue
    if not signs:
        cancel_date = decision_date + timedelta(days=14)
        if cancel_date <= END_DATE:
            event(next_time(cancel_date), status="CANCELLED")
        continue
    if signing_date > END_DATE:
        continue

    # ---- Signing + deposit payment ----
    paid = 0

    def pay(when, amount):
        payments.append({
            "paymentId": f"PM{len(payments) + 1:07d}",
            "contractNumber": contract_number,
            "clientId": client["clientId"],
            "amount": amount,
            "currency": "KES",
            "paymentDate": iso(when),
            "channel": rng.choices(["MOBILE_MONEY", "CASH_AT_AGENT", "BANK"],
                                   weights=[0.85, 0.10, 0.05])[0],
        })

    sign_time = next_time(signing_date)
    pay(sign_time, plan["deposit"])
    paid += plan["deposit"]
    event(sign_time, signingDate=iso(signing_date), status="SIGNED", totalPaid=paid)

    if install_date > END_DATE:
        continue
    event(next_time(install_date), installationDate=iso(install_date), status="ACTIVE")

    # ---- Regular payments until paid off, repossessed, or the year ends ----
    last_pay = install_date
    while True:
        if payer == "good":
            gap, factor = rng.randint(1, 4), rng.uniform(1.0, 1.3)
        elif payer == "average":
            gap, factor = rng.randint(3, 12), rng.uniform(0.7, 1.1)
        else:
            gap = rng.randint(46, 90) if rng.random() < 0.08 else rng.randint(5, 40)
            factor = rng.uniform(0.4, 0.9)

        # Poor payers who go 45+ days without paying get repossessed
        if gap > 45:
            repo_date = last_pay + timedelta(days=45)
            if repo_date <= END_DATE:
                event(next_time(repo_date), repossessionDate=iso(repo_date),
                      status="REPOSSESSED")
            break

        pay_date = last_pay + timedelta(days=gap)
        if pay_date > END_DATE:
            break
        amount = max(50, round_to_10(plan["dailyRate"] * gap * factor))
        completed = paid + amount >= plan["totalCost"]
        if completed:
            amount = plan["totalCost"] - paid  # last payment clears the balance exactly
        pay_time = next_time(pay_date)
        pay(pay_time, amount)
        paid += amount
        if completed:
            event(pay_time, totalPaid=paid, completionDate=iso(pay_date), status="COMPLETED")
            break
        event(pay_time, totalPaid=paid)
        last_pay = pay_date


# =============================================================================
# 4. TURN EVENTS INTO DAILY API DUMPS
# =============================================================================

# ---- Contracts: one end-of-day snapshot per contract per day it changed ----
CONTRACT_FIELDS = ["contractNumber", "clientId", "productId", "pricingPlanId", "agentId",
                   "supervisorId", "branchId", "organisationId", "entryDate",
                   "creditDecisionDate", "creditDecision", "signingDate",
                   "installationDate", "repossessionDate", "completionDate", "status",
                   "totalCost", "totalPaid", "remainingDebt", "updatedAt"]

events_by_contract = defaultdict(list)
for cn, when, changes in contract_events:
    events_by_contract[cn].append((when, changes))

contracts_by_day = defaultdict(list)
for cn, evts in events_by_contract.items():
    state = dict.fromkeys(CONTRACT_FIELDS)
    state["totalPaid"] = 0
    for i, (when, changes) in enumerate(evts):
        state.update(changes)
        state["remainingDebt"] = state["totalCost"] - state["totalPaid"]
        state["updatedAt"] = iso(when)
        is_last_of_day = i == len(evts) - 1 or evts[i + 1][0].date() != when.date()
        if is_last_of_day:
            contracts_by_day[when.date()].append(dict(state))

# ---- Payments: land on their payment day, unless late or duplicated ----
payments_by_day = defaultdict(list)
n_late = n_dupes = 0
for p in payments:
    pay_day = datetime.fromisoformat(p["paymentDate"]).date()
    landing_day = pay_day
    if rng_mess.random() < LATE_PAYMENT_RATE:
        landing_day = pay_day + timedelta(days=rng_mess.randint(1, 5))
        n_late += 1
    payments_by_day[landing_day].append(p)
    if rng_mess.random() < DUPLICATE_PAYMENT_RATE:
        dupe_day = landing_day + timedelta(days=rng_mess.randint(0, 3))
        payments_by_day[dupe_day].append(dict(p))  # same paymentId sent again
        n_dupes += 1

# ---- Clients: land on the day they were created ----
clients_by_day = defaultdict(list)
for c in clients:
    clients_by_day[client_landing[c["clientId"]]].append(c)

# ---- Product category list, optionally missing some products ----
unmapped = set(rng_mess.sample([p[0] for p in PRODUCTS], UNMAPPED_PRODUCTS))
category_rows = [(p_id, cat) for p_id, _n, cat, _p in PRODUCTS if p_id not in unmapped]


# =============================================================================
# 5. WRITE FILES
# =============================================================================

out = Path(OUTPUT_DIR)
prepare_output_dir(out)

ref = out / "reference"
ref.mkdir(parents=True, exist_ok=True)
(ref / "branches.json").write_text(json.dumps(branches, indent=2))
(ref / "products.json").write_text(json.dumps(products, indent=2))
(ref / "pricing_plans.json").write_text(json.dumps(pricing_plans, indent=2))
with open(ref / "product_categories.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["productId", "category"])
    writer.writerows(category_rows)

for day, rows in contracts_by_day.items():
    write_jsonl(out / "contracts" / f"dt={day}" / "contracts.jsonl", rows)
for day, rows in payments_by_day.items():
    write_jsonl(out / "payments" / f"dt={day}" / "payments.jsonl", rows)
for day, rows in clients_by_day.items():
    write_jsonl(out / "clients" / f"dt={day}" / "clients.jsonl", rows)

# Agents API: a FULL list every day, showing each agent's branch on that day
day = START_DATE
while day <= END_DATE:
    rows = []
    for a in agents:
        b = agent_branch_on(a["agentId"], day)
        rows.append({"agentId": a["agentId"], "agentName": a["agentName"],
                     "branchId": b, "supervisorId": supervisor_of_branch[b],
                     "hireDate": iso(a["hireDate"]), "snapshotDate": iso(day)})
    write_jsonl(out / "agents" / f"dt={day}" / "agents.jsonl", rows)
    day += timedelta(days=1)

# =============================================================================
# 6. SUMMARY
# =============================================================================

final_status = defaultdict(int)
for cn, evts in events_by_contract.items():
    status = None
    for _when, changes in evts:
        status = changes.get("status", status)
    final_status[status] += 1

n_movers = sum(1 for h in branch_history.values() if len(h) > 1)
print(f"Wrote data to {out}")
print(f"  clients:        {len(clients):,}")
print(f"  contracts:      {len(events_by_contract):,}  "
      f"({sum(len(v) for v in contracts_by_day.values()):,} daily contract records)")
print(f"  payments:       {len(payments):,}  (KES {sum(p['amount'] for p in payments):,})")
print(f"  final statuses: {dict(sorted(final_status.items()))}")
print(f"  messy data:     {n_movers} agent moves, {n_late} late payments, "
      f"{n_dupes} duplicate payments, unmapped products: {sorted(unmapped) or 'none'}")