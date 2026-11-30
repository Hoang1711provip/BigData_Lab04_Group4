"""T5: verify the Action Server append-only SHA-256 audit hash chain.

This file is independent of the frozen templates/decision_impl.py.
"""

import hashlib
import json
import re


_SHA256_HEX = re.compile(r"[0-9a-f]{64}\Z")
_REQUIRED_FIELDS = (
    "seq", "time_utc", "actor", "action", "object_id",
    "details", "prev_hash", "hash",
)


def verify_audit(events: list[dict], anchor: dict) -> bool:
    """Return True only for an intact, correctly anchored audit log.

    Entries use the exact canonical JSON scheme used by src/common.py:
    sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False.
    """
    if not isinstance(events, list) or not isinstance(anchor, dict):
        return False

    count = anchor.get("count")
    last_hash = anchor.get("last_hash")
    if type(count) is not int or count < 0:
        return False
    if not isinstance(last_hash, str) or _SHA256_HEX.fullmatch(last_hash) is None:
        return False
    if count != len(events):
        return False

    previous_hash = "0" * 64
    for expected_seq, entry in enumerate(events, start=1):
        if not isinstance(entry, dict):
            return False
        if any(field not in entry for field in _REQUIRED_FIELDS):
            return False
        if type(entry["seq"]) is not int or entry["seq"] != expected_seq:
            return False
        if any(not isinstance(entry[field], str)
               for field in ("time_utc", "actor", "action", "object_id")):
            return False
        if not isinstance(entry["details"], dict):
            return False
        prev_hash = entry["prev_hash"]
        given_hash = entry["hash"]
        if (not isinstance(prev_hash, str) or not isinstance(given_hash, str)
                or _SHA256_HEX.fullmatch(prev_hash) is None
                or _SHA256_HEX.fullmatch(given_hash) is None):
            return False
        if prev_hash != previous_hash:
            return False

        unsigned_entry = {key: value for key, value in entry.items() if key != "hash"}
        try:
            payload = json.dumps(
                unsigned_entry,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            computed_hash = hashlib.sha256(payload).hexdigest()
        except (TypeError, ValueError, OverflowError, UnicodeError):
            return False
        if given_hash != computed_hash:
            return False
        previous_hash = given_hash

    return last_hash == previous_hash
