import pandas as pd

from claimwatch.contracts.engine import evaluate, load_contracts
from claimwatch.monitor.profile import psi, shape
from claimwatch.x12.generator import DEFAULT_INCIDENTS, Incident, generate
from claimwatch.x12.parser import X12Error, parse_835, parse_837, segments

CONTRACTS = load_contracts("contracts/bronze.yml")


def _first(world, kind, day=None):
    return next(f for f in world.files if f["kind"] == kind and (day is None or f["day"] == day))


def test_isa_declares_delimiters():
    w = generate(days=3, claims_per_day=20, incidents=[])
    segs, comp = segments(_first(w, "837")["text"])
    assert segs[0][0] == "ISA" and comp == ":" and segs[-1][0] == "IEA"


def test_837_and_835_roundtrip():
    w = generate(days=20, claims_per_day=40, incidents=[])
    c = parse_837(_first(w, "837")["text"], "f", 0)
    assert len(c["claims"]) > 10
    assert all(len(x["billing_npi"]) == 10 for x in c["claims"])
    assert {x["claim_id"] for x in c["claim_lines"]} <= {x["claim_id"] for x in c["claims"]}
    r = parse_835(_first(w, "835")["text"], "g", 9)
    assert r["remits"] and all(x["trace_number"] for x in r["remits"])
    paid = [x for x in r["remits"] if x["status_code"] == "1"]
    assert all(x["paid_amount"] <= x["charge_amount"] for x in paid)


def test_bad_interchange_rejected():
    import pytest

    with pytest.raises(X12Error):
        segments("GS*HC*X~")


def test_incidents_change_what_is_sent():
    dots = Incident("icd_dots", 0, 5, None, "claim_diagnoses", "icd10", "")
    w = generate(days=2, claims_per_day=60, incidents=[dots])
    f = next(f for f in w.files if f["kind"] == "837" and "CH2" in f["name"])
    codes = [d["icd10"] for d in parse_837(f["text"], "f", 0)["claim_diagnoses"]]
    assert any("." in c for c in codes)


def test_contract_blocks_truncated_npi_and_warns_on_dots():
    df = pd.DataFrame({"claim_id": ["C0000001", "C0000002"], "billing_npi": ["1234567890", "123456789"],
                       "payer_id": ["PY1", "PY1"], "member_id": ["M1", "M2"], "total_charge": [100.0, 50.0]})
    keep, bad, v = evaluate("claims", df, CONTRACTS["claims"])
    assert list(bad["claim_id"]) == ["C0000002"] and len(keep) == 1
    assert {(x.column, x.rule, x.severity) for x in v} == {("billing_npi", "pattern", "block")}
    dx = pd.DataFrame({"claim_id": ["C1", "C2"], "seq": [1, 1], "icd10": ["E119", "E11.9"]})
    keep, bad, v = evaluate("claim_diagnoses", dx, CONTRACTS["claim_diagnoses"])
    assert len(keep) == 2 and v[0].severity == "warn" and v[0].rows == 1


def test_duplicate_remit_across_batches_is_blocked():
    row = {"claim_id": "C1", "trace_number": "T1", "status_code": "1", "payer_id": "PY1", "charge_amount": 10.0,
           "paid_amount": 8.0}
    df = pd.DataFrame([row])
    keep, bad, _ = evaluate("remits", df, CONTRACTS["remits"], existing_keys=set())
    assert len(keep) == 1
    keep, bad, v = evaluate("remits", df, CONTRACTS["remits"], existing_keys={("C1", "T1")})
    assert len(bad) == 1 and v[0].rule == "unique_key"


def test_semantic_incidents_pass_contracts_by_design():
    """CARC 252, status 19 and payer 'PY05' are all *valid-looking*: no contract can catch them."""
    adj = pd.DataFrame({"claim_id": ["C1"], "group_code": ["CO"], "carc": ["252"], "amount": [10.0]})
    assert evaluate("remit_adjustments", adj, CONTRACTS["remit_adjustments"])[2] == []
    rem = pd.DataFrame([{"claim_id": "C1", "trace_number": "T", "status_code": "19", "payer_id": "PY05",
                         "charge_amount": 10.0, "paid_amount": 8.0}])
    assert evaluate("remits", rem, CONTRACTS["remits"])[2] == []


def test_shape_signature_and_psi():
    assert shape("1234567890") == "9999999999" and shape("E11.9") == "A99.9" and shape(None) == "<null>"
    a = pd.Series({"A99": 0.5, "A999": 0.5})
    assert psi(a, a) < 1e-6 and psi(pd.Series({"A9.9": 1.0}), a) > 1.0


def test_every_incident_names_a_root_column():
    assert all(i.root_table and i.root_column for i in DEFAULT_INCIDENTS)
    assert len({i.kind for i in DEFAULT_INCIDENTS}) == len(DEFAULT_INCIDENTS)
