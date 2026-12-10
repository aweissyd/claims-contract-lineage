"""X12 837P / 835 -> bronze rows.

Tolerant of delimiters declared in the ISA (element separator ISA[3], component separator
ISA-16, segment terminator after ISA-16), as real interchanges vary. The parser does not
"fix" data: an RD8 date it cannot read becomes NULL, and an NPI arrives as sent. Judging the
data is the contracts' job, not the parser's.
"""

from __future__ import annotations

from datetime import datetime


class X12Error(ValueError):
    pass


def segments(text: str) -> tuple[list[list[str]], str]:
    text = text.lstrip()
    if not text.startswith("ISA") or len(text) < 106:
        raise X12Error("interchange must start with a 106-char ISA segment")
    elem, comp, term = text[3], text[104], text[105]
    segs = [s.strip() for s in text.split(term) if s.strip()]
    return [s.split(elem) for s in segs], comp


def _d8(value: str) -> str | None:
    try:
        return datetime.strptime(value, "%Y%m%d").date().isoformat()
    except ValueError:
        return None


def parse_837(text: str, file_name: str, file_day: int) -> dict[str, list[dict]]:
    segs, comp = segments(text)
    claims, lines, dx = [], [], []
    npi = payer = member = None
    claim = None
    line_no = 0
    for s in segs:
        tag = s[0]
        if tag == "NM1" and s[1] == "85":
            npi = s[9] if len(s) > 9 else None
        elif tag == "NM1" and s[1] == "IL":
            member = s[9] if len(s) > 9 else None
        elif tag == "NM1" and s[1] == "PR":
            payer = s[9] if len(s) > 9 else None
        elif tag == "CLM":
            claim = {"claim_id": s[1], "billing_npi": npi, "payer_id": payer, "member_id": member,
                     "total_charge": float(s[2]), "place_of_service": s[5].split(comp)[0],
                     "file_name": file_name, "received_day": file_day}
            claims.append(claim)
            line_no = 0
        elif tag == "HI" and claim:
            for i, item in enumerate(s[1:], start=1):
                q, _, code = item.partition(comp)
                dx.append({"claim_id": claim["claim_id"], "seq": i, "qualifier": q, "icd10": code})
        elif tag == "SV1" and claim:
            line_no += 1
            proc = s[1].split(comp)
            lines.append({"claim_id": claim["claim_id"], "line_no": line_no, "cpt": proc[1] if len(proc) > 1 else proc[0],
                          "line_charge": float(s[2]), "units": float(s[4] or 1), "service_date": None})
        elif tag == "DTP" and s[1] == "472" and lines and claim:
            lines[-1]["service_date"] = _d8(s[3]) if s[2] == "D8" else None
    return {"claims": claims, "claim_lines": lines, "claim_diagnoses": dx}


def parse_835(text: str, file_name: str, file_day: int) -> dict[str, list[dict]]:
    segs, _ = segments(text)
    remits, adj = [], []
    trace = payer = paid_date = None
    current = None
    for s in segs:
        tag = s[0]
        if tag == "BPR":
            paid_date = _d8(s[16]) if len(s) > 16 else None
        elif tag == "TRN":
            trace = s[2]
        elif tag == "N1" and s[1] == "PR":
            payer = s[4] if len(s) > 4 else None
        elif tag == "CLP":
            current = {"claim_id": s[1], "status_code": s[2], "charge_amount": float(s[3]),
                       "paid_amount": float(s[4]), "patient_resp": float(s[5] or 0), "payer_claim_id": s[7],
                       "payer_id": payer, "trace_number": trace, "paid_date": paid_date,
                       "file_name": file_name, "received_day": file_day}
            remits.append(current)
        elif tag == "CAS" and current:
            for k in range(2, len(s) - 1, 3):  # CAS repeats (reason, amount, qty) triplets
                if s[k]:
                    adj.append({"claim_id": current["claim_id"], "trace_number": trace, "group_code": s[1],
                                "carc": s[k], "amount": float(s[k + 1])})
    return {"remits": remits, "remit_adjustments": adj}
