"""Four assessed decision functions. Complete all four BEFORE freezing your policy.

Use Decimal with ROUND_HALF_UP. Do not read label files inside fit_baseline or score_event.
See schemas/decision_contract.json and Lab4_Decision_Support_Data_Driven_Action.docx
for exact formulas and edge-case specifications.
"""

from collections import defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


def _parse_utc(ts: str) -> datetime:
    if not isinstance(ts, str) or not ts:
        raise ValueError(f"Invalid timestamp: {ts}")
    # Xử lý định dạng ISO-8601 kết thúc bằng Z
    if ts.endswith("Z"):
        ts = ts[:-1] + "+00:00"
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None:
        raise ValueError(f"Timestamp missing timezone: {ts}")
    return dt


def _decimal_median(values: list[Decimal]) -> Decimal:
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return (s[mid - 1] + s[mid]) / Decimal("2")


def fit_baseline(rows: list[dict], contract: dict) -> dict[str, dict]:
    """Fit per-sensor historical location and scale parameters on past Silver data."""
    cutoff_dt = _parse_utc(contract["fit_cutoff_utc"])
    min_temp = Decimal(str(contract["min_temperature_c"]))
    max_temp = Decimal(str(contract["max_temperature_c"]))
    mad_scale = Decimal(str(contract["mad_scale"]))
    scale_floor = Decimal(str(contract["scale_floor_c"]))

    seen_ids: set[str] = set()
    sensor_temps: dict[str, list[Decimal]] = defaultdict(list)

    for row in rows:
        # 1. Kiểm tra trùng record_id
        rec_id = row.get("record_id")
        if not rec_id or rec_id in seen_ids:
            raise ValueError(f"Duplicate or missing record_id: {rec_id}")
        seen_ids.add(rec_id)

        # 2. Kiểm tra mốc thời gian bitemporal cutoff
        event_dt = _parse_utc(row.get("event_time_utc"))
        ingest_dt = _parse_utc(row.get("ingest_time_utc"))
        if event_dt >= cutoff_dt or ingest_dt >= cutoff_dt:
            raise ValueError(
                f"Row {rec_id} violates cutoff {contract['fit_cutoff_utc']}: "
                f"event={row.get('event_time_utc')}, ingest={row.get('ingest_time_utc')}"
            )

        # 3. Kiểm tra nhiệt độ hợp lệ và trong khoảng [-30.00, 60.00]
        raw_temp = row.get("temperature_c")
        if raw_temp is None or isinstance(raw_temp, bool):
            raise ValueError(f"Invalid temperature_c in {rec_id}: {raw_temp}")
        try:
            temp = Decimal(str(raw_temp))
        except InvalidOperation as exc:
            raise ValueError(f"Unparseable temperature_c in {rec_id}: {raw_temp}") from exc

        if not temp.is_finite() or temp < min_temp or temp > max_temp:
            raise ValueError(f"Out-of-range or non-finite temperature_c in {rec_id}: {temp}")

        sensor_id = row.get("sensor_id")
        if not sensor_id:
            raise ValueError(f"Missing sensor_id in {rec_id}")

        sensor_temps[sensor_id].append(temp)

    # 4. Tính Median, MAD và Scale cho từng cảm biến
    result: dict[str, dict] = {}
    for sensor_id in sorted(sensor_temps.keys()):
        temps = sensor_temps[sensor_id]
        med = _decimal_median(temps)
        abs_devs = [abs(x - med) for x in temps]
        mad = _decimal_median(abs_devs)
        scale = max(mad_scale * mad, scale_floor)

        result[sensor_id] = {
            "n": len(temps),
            "median_c": str(med.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
            "mad_c": str(mad.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
            "scale_c": str(scale.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
        }

    return result


def score_event(event: dict, baseline: dict, threshold: str, contract: dict) -> dict:
    """Score a single observation and route it to HOLD, ALERT, or NORMAL.

    Returns:
        {"score": str (6 decimal places) | None, "route": str, "reason": str}

    Priority order:
        1. Missing sensor in baseline or n < 30 -> {"score": None, "route": "HOLD", "reason": "INSUFFICIENT_BASELINE"}
        2. Unparseable, non-finite, or out-of-range temperature_c -> {"score": None, "route": "HOLD", "reason": "INVALID_VALUE"}
        3. Compute score = round_half_up(|temperature_c - median_c| / scale_c, 6)
        4. Arrival lag (ingest_time_utc - event_time_utc) > 900s -> {"score": score_str, "route": "HOLD", "reason": "LATE_FOR_ACTION"}
        5. Fresh event with Decimal(score_str) >= Decimal(str(threshold)) -> {"score": score_str, "route": "ALERT", "reason": "THRESHOLD"}
        6. Otherwise -> {"score": score_str, "route": "NORMAL", "reason": "BELOW_THRESHOLD"}
    """
    raise NotImplementedError("T2: implement score_event")


def evaluate(predictions: list[dict], labels: dict[str, int], contract: dict) -> dict:
    """Compute confusion counts, coverage, eligible vs. end-to-end recall, and proxy cost.

    Returns a dict with 17 keys:
        n, eligible, hold, tp, fp, tn, fn, alerts, positive_total, held_positive,
        precision, recall, f1, coverage, end_to_end_recall, cost_units, cost.

    Requirements:
        - Raise ValueError if prediction record_ids contain duplicates, do not match
          labels keys 1-to-1, or if any label is not in {0, 1}.
        - Compute tp, fp, tn, fn over eligible rows (ALERT and NORMAL) only.
        - Return None for any ratio whose denominator is 0.
        - Include held_positive in positive_total for end_to_end_recall = tp / positive_total.
        - cost_units = 50*fn + 10*fp + 2*alerts + 10*hold; cost = cost_units / 10.
    """
    raise NotImplementedError("T2: implement evaluate")


def make_action_key(team_id: str, event: dict, policy_id: str) -> str:
    """Build a deterministic SHA-256 semantic idempotency key for an event and policy.

    Hash UTF-8 json.dumps of:
        [team_id, event["source_object"], int(event["source_row"]),
         event["source_sha256"], event["record_id"], policy_id]
    with ensure_ascii=False and separators=(",", ":").
    Never include batch_id, checkpoint path, arrival order, or wall-clock timestamps.
    """
    raise NotImplementedError("T3: implement make_action_key")
