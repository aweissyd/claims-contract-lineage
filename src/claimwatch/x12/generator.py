"""Synthetic 837P (claims) and 835 (remittance) X12 files, with injectable upstream incidents.

Each simulated day produces one 837P file per clearinghouse batch and one 835 per payer that
paid that day. Incidents are injected where real ones originate: in what a payer or a
clearinghouse *sends*, so they reach the platform exactly as production data would. Every
incident records its ground-truth root column for the RCA evaluation.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

PAYERS = {"PY1": ("Northwind Health", 0.07, (6, 14)), "PY2": ("Summit Mutual", 0.11, (10, 25)),
          "PY3": ("Bluegate Care", 0.09, (5, 12)), "PY4": ("Crescent Medicaid", 0.15, (14, 30)),
          "PY5": ("Harbor Medicare Adv", 0.06, (8, 16))}
#                 name                denial rate   days-to-pay range
CPT = {"99213": 110.0, "99214": 165.0, "99203": 140.0, "93000": 60.0, "80053": 45.0, "36415": 15.0,
       "71046": 90.0, "97110": 75.0, "90471": 25.0, "G0439": 175.0}
DX = {"E119": "diabetes", "E1165": "diabetes", "I10": "hypertension", "I5022": "heart_failure",
      "N183": "ckd", "J449": "copd", "M545": "other", "R079": "other", "Z0000": "other", "J069": "other"}
DENIAL_CARC = [("16", "missing_info", 0.35), ("50", "medical_necessity", 0.25), ("197", "authorization", 0.25),
               ("29", "timely_filing", 0.15)]
PAYER_FACTOR = {"PY1": 0.82, "PY2": 0.74, "PY3": 0.88, "PY4": 0.55, "PY5": 0.78}
START = date(2026, 1, 5)


@dataclass(frozen=True)
class Incident:
    kind: str
    start_day: int
    end_day: int                 # inclusive
    payer: str | None            # payer whose data is affected (None = provider-side)
    root_table: str
    root_column: str
    description: str

    def active(self, day: int, payer: str | None = None) -> bool:
        return self.start_day <= day <= self.end_day and (self.payer is None or payer is None or payer == self.payer)


DEFAULT_INCIDENTS = [
    Incident("carc_remap", 48, 56, "PY2", "remit_adjustments", "carc",
             "PY2 remaps missing-information denials from CARC 16 to CARC 252 (a valid code)"),
    Incident("icd_dots", 52, 57, None, "claim_diagnoses", "icd10",
             "clearinghouse CH2 starts sending ICD-10 codes with the decimal point"),
    Incident("cents", 55, 61, "PY3", "remits", "paid_amount",
             "PY3's new 835 engine reports CLP04 paid amount in cents"),
    Incident("status_code", 60, 66, "PY4", "remits", "status_code",
             "PY4 sends CLP02 = 19 (processed as primary, forwarded) instead of 1"),
    Incident("duplicate_835", 64, 64, "PY1", "remits", "trace_number",
             "PY1 re-sends the day-34 835 (same TRN trace number)"),
    Incident("npi_truncation", 68, 74, None, "claims", "billing_npi",
             "clearinghouse CH1 mapping change drops the last digit of the billing NPI"),
    Incident("payer_id_remap", 71, 77, "PY5", "remits", "payer_id",
             "PY5 switches its payer identifier to 'PY05' in 835 N1*PR"),
    Incident("date_format", 76, 81, None, "claim_lines", "service_date",
             "CH2 sends DTP*472 as an RD8 range instead of a D8 date"),
]


@dataclass
class World:
    providers: list[dict]
    days: int
    files: list[dict] = field(default_factory=list)     # {"day", "kind", "name", "payer", "text"}
    incidents: list[Incident] = field(default_factory=list)


def _isa(sender: str, receiver: str, ctrl: int, d: date, gs: str, st: str, version: str) -> list[str]:
    ds = d.strftime("%y%m%d")
    return [f"ISA*00*          *00*          *ZZ*{sender:<15}*ZZ*{receiver:<15}*{ds}*1200*^*00501*{ctrl:09d}*0*P*:",
            f"GS*{gs}*{sender}*{receiver}*{d:%Y%m%d}*1200*{ctrl}*X*{version}", f"ST*{st}*0001*{version}"]


def _close(segs: list[str], ctrl: int) -> str:
    n = len(segs) - 2 + 1  # ST..SE inclusive (ISA, GS not counted)
    segs += [f"SE*{n}*0001", f"GE*1*{ctrl}", f"IEA*1*{ctrl:09d}"]
    return "~\n".join(segs) + "~\n"


def generate(days: int = 90, claims_per_day: int = 400, n_providers: int = 40, seed: int = 31,
             incidents: list[Incident] | None = None) -> World:
    r = random.Random(seed)
    incidents = DEFAULT_INCIDENTS if incidents is None else incidents
    specialties = ["family_medicine", "cardiology", "internal_medicine", "orthopedics", "pediatrics"]
    providers = [{"npi": f"1{r.randint(100000000, 999999999)}", "name": f"Clinic {i:02d}",
                  "specialty": r.choice(specialties), "clearinghouse": "CH1" if i % 2 == 0 else "CH2"}
                 for i in range(n_providers)]
    world = World(providers, days, incidents=list(incidents))
    ctrl = 0
    pending: dict[int, list[dict]] = {}  # adjudication day -> claims to remit
    claim_no = 0
    for day in range(days):
        d = START + timedelta(days=day)
        weekday_factor = 0.45 if d.weekday() >= 5 else 1.0
        by_ch: dict[str, list[dict]] = {"CH1": [], "CH2": []}
        for _ in range(int(claims_per_day * weekday_factor * r.uniform(0.9, 1.1))):
            claim_no += 1
            prov = r.choice(providers)
            payer = r.choices(list(PAYERS), weights=[30, 20, 20, 15, 15])[0]
            lines = [(c, CPT[c], r.choice([1, 1, 1, 2])) for c in r.sample(list(CPT), r.randint(1, 3))]
            dos = d - timedelta(days=r.randint(0, 4))
            claim = {"id": f"C{claim_no:07d}", "prov": prov, "payer": payer, "member": f"M{r.randint(1, 9000):05d}",
                     "lines": lines, "dx": r.sample(list(DX), r.randint(1, 3)), "dos": dos, "day": day}
            by_ch[prov["clearinghouse"]].append(claim)
            lo, hi = PAYERS[payer][2]
            pending.setdefault(day + r.randint(lo, hi), []).append(claim)
        for ch, claims in by_ch.items():
            if claims:
                ctrl += 1
                world.files.append({"day": day, "kind": "837", "name": f"837_{ch}_{d:%Y%m%d}.x12", "payer": None,
                                    "text": _render_837(claims, ch, ctrl, d, day, incidents)})
        todays = pending.pop(day, [])
        for payer in PAYERS:
            batch = [c for c in todays if c["payer"] == payer]
            if not batch:
                continue
            ctrl += 1
            text = _render_835(batch, payer, ctrl, d, day, incidents, r)
            world.files.append({"day": day, "kind": "835", "name": f"835_{payer}_{d:%Y%m%d}.x12", "payer": payer,
                                "text": text})
            if any(i.kind == "duplicate_835" and i.active(day, payer) for i in incidents):
                world.files.append({"day": day, "kind": "835", "name": f"835_{payer}_{d:%Y%m%d}_resend.x12",
                                    "payer": payer, "text": text})
    return world


def _render_837(claims: list[dict], ch: str, ctrl: int, d: date, day: int, incidents: list[Incident]) -> str:
    segs = _isa(ch, "DATAPLAT", ctrl, d, "HC", "837", "005010X222A1")
    segs.append(f"BHT*0019*00*{ch}{ctrl}*{d:%Y%m%d}*1200*CH")
    trunc = any(i.kind == "npi_truncation" and i.active(day) for i in incidents) and ch == "CH1"
    dots = any(i.kind == "icd_dots" and i.active(day) for i in incidents) and ch == "CH2"
    rd8 = any(i.kind == "date_format" and i.active(day) for i in incidents) and ch == "CH2"
    hl = 0
    for c in claims:
        hl += 1
        npi = c["prov"]["npi"][:-1] if trunc else c["prov"]["npi"]
        segs += [f"HL*{hl}**20*1", f"NM1*85*2*{c['prov']['name'].upper()}*****XX*{npi}", f"HL*{hl + 1}*{hl}*22*0",
                 "SBR*P*18*******CI", f"NM1*IL*1*MEMBER*{c['member']}****MI*{c['member']}",
                 f"NM1*PR*2*{PAYERS[c['payer']][0].upper()}*****PI*{c['payer']}"]
        hl += 1
        total = sum(p * u for _, p, u in c["lines"])
        segs.append(f"CLM*{c['id']}*{total:.2f}***11:B:1*Y*A*Y*Y")
        codes = [(f"{x[:3]}.{x[3:]}" if dots and len(x) > 3 else x) for x in c["dx"]]
        segs.append("HI*" + "*".join(f"{'ABK' if i == 0 else 'ABF'}:{x}" for i, x in enumerate(codes)))
        for n, (cpt, price, units) in enumerate(c["lines"], start=1):
            ds = f"RD8*{c['dos']:%Y%m%d}-{c['dos']:%Y%m%d}" if rd8 else f"D8*{c['dos']:%Y%m%d}"
            segs += [f"LX*{n}", f"SV1*HC:{cpt}*{price * units:.2f}*UN*{units}***1", f"DTP*472*{ds}"]
    return _close(segs, ctrl)


def _render_835(claims: list[dict], payer: str, ctrl: int, d: date, day: int, incidents: list[Incident],
                r: random.Random) -> str:
    cents = any(i.kind == "cents" and i.active(day, payer) for i in incidents)
    remap = any(i.kind == "carc_remap" and i.active(day, payer) for i in incidents)
    status19 = any(i.kind == "status_code" and i.active(day, payer) for i in incidents)
    pid = "PY05" if any(i.kind == "payer_id_remap" and i.active(day, payer) for i in incidents) else payer
    body: list[str] = []
    total_paid = 0.0
    for c in claims:
        charge = sum(p * u for _, p, u in c["lines"])
        denied = r.random() < PAYERS[payer][1]
        if denied:
            carc = r.choices([x[0] for x in DENIAL_CARC], weights=[x[2] for x in DENIAL_CARC])[0]
            if remap and carc == "16":
                carc = "252"
            paid, resp = 0.0, 0.0
            cas = [f"CAS*CO*{carc}*{charge:.2f}"]
            status = "4"
        else:
            allowed = charge * PAYER_FACTOR[payer] * r.uniform(0.95, 1.05)
            resp = round(allowed * r.choice([0.0, 0.1, 0.2]), 2)
            paid = round(allowed - resp, 2)
            cas = [f"CAS*CO*45*{charge - allowed:.2f}"] + ([f"CAS*PR*2*{resp:.2f}"] if resp else [])
            status = "19" if status19 else "1"
        total_paid += paid
        shown = paid * 100 if cents else paid
        body += [f"CLP*{c['id']}*{status}*{charge:.2f}*{shown:.2f}*{resp:.2f}*12*{payer}{c['id'][1:]}", *cas]
    head = _isa(payer, "DATAPLAT", ctrl, d, "HP", "835", "005010X221A1")
    head += [f"BPR*I*{total_paid:.2f}*C*ACH*CCP*01*999999999*DA*123456*1512345678**01*888888888*DA*654321*{d:%Y%m%d}",
             f"TRN*1*{payer}TRN{ctrl:07d}*1512345678", f"N1*PR*{PAYERS[payer][0].upper()}*XV*{pid}"]
    return _close(head + body, ctrl)
