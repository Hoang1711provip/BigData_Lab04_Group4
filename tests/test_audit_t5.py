"""Supplementary local tests for the T5 audit implementation."""
import copy
import hashlib
import json
import unittest

from templates.audit_impl import verify_audit


def hash_entry(entry):
    return hashlib.sha256(json.dumps(
        entry, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False,
    ).encode("utf-8")).hexdigest()


def sample_log():
    events = []
    prev_hash = "0" * 64
    for seq in (1, 2, 3):
        entry = {
            "seq": seq, "time_utc": "2026-11-30T00:00:00+00:00",
            "actor": "reviewer-é", "action": "APPROVED",
            "object_id": str(seq), "details": {"reason": "sensor check"},
            "prev_hash": prev_hash,
        }
        entry["hash"] = hash_entry(entry)
        events.append(entry)
        prev_hash = entry["hash"]
    return events, {"count": len(events), "last_hash": prev_hash}


class AuditT5Tests(unittest.TestCase):
    def test_original(self):
        log, anchor = sample_log()
        self.assertTrue(verify_audit(log, anchor))

    def test_tampered_fields(self):
        log, anchor = sample_log()
        for field, value in [("actor", "forged"), ("seq", 9),
                             ("prev_hash", "0" * 64), ("details", {"a": 1})]:
            tampered = copy.deepcopy(log)
            tampered[1][field] = value
            self.assertFalse(verify_audit(tampered, anchor), field)

    def test_truncation(self):
        log, anchor = sample_log()
        self.assertFalse(verify_audit(log[:-1], anchor))

    def test_rehash_with_old_anchor(self):
        log, anchor = sample_log()
        tampered = copy.deepcopy(log)
        tampered[0]["actor"] = "forged"
        prev = "0" * 64
        for entry in tampered:
            entry["prev_hash"] = prev
            entry["hash"] = hash_entry({k: v for k, v in entry.items() if k != "hash"})
            prev = entry["hash"]
        self.assertFalse(verify_audit(tampered, anchor))

    def test_empty(self):
        self.assertTrue(verify_audit([], {"count": 0, "last_hash": "0" * 64}))
        self.assertFalse(verify_audit([], {"count": 1, "last_hash": "0" * 64}))

    def test_malformed(self):
        log, anchor = sample_log()
        bad = copy.deepcopy(log)
        del bad[0]["hash"]
        self.assertFalse(verify_audit(bad, anchor))
        bad = copy.deepcopy(log)
        bad[0]["seq"] = True
        self.assertFalse(verify_audit(bad, anchor))
        bad = copy.deepcopy(log)
        bad[0]["details"] = {"nan": float('nan')}
        self.assertFalse(verify_audit(bad, anchor))
        self.assertFalse(verify_audit(log, {"count": True, "last_hash": anchor["last_hash"]}))


if __name__ == "__main__":
    unittest.main()
