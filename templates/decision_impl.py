import hashlib
import json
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
    """Score a single observation and route it to HOLD, ALERT, or NORMAL."""

    # STEP 1: Check baseline
    sensor_id = event.get("sensor_id")
    stats = baseline.get(sensor_id)

    min_rows = int(contract["min_baseline_rows"])

    if stats is None or int(stats["n"]) < min_rows:
        return {
            "score": None,
            "route": "HOLD",
            "reason": "INSUFFICIENT_BASELINE"
        }

    # STEP 2: Validate temperature
    raw_temp = event.get("temperature_c")

    try:
        if raw_temp is None or isinstance(raw_temp, bool):
            raise ValueError("Invalid temperature")

        temp = Decimal(str(raw_temp))

        min_temp = Decimal(str(contract["min_temperature_c"]))
        max_temp = Decimal(str(contract["max_temperature_c"]))

        if (
            not temp.is_finite()
            or temp < min_temp
            or temp > max_temp
        ):
            raise ValueError("Temperature out of range")

        median = Decimal(str(stats["median_c"]))
        scale = Decimal(str(stats["scale_c"]))

        if not median.is_finite() or not scale.is_finite() or scale <= 0:
            raise ValueError("Invalid baseline statistics")

    except (ValueError, TypeError, InvalidOperation, KeyError):
        return {
            "score": None,
            "route": "HOLD",
            "reason": "INVALID_VALUE"
        }

    # STEP 3: Calculate Robust Z-Score
    places = int(contract["score_decimal_places"])
    quantum = Decimal("1").scaleb(-places)

    score = (abs(temp - median) / scale).quantize(
        quantum,
        rounding=ROUND_HALF_UP
    )

    score_str = format(score, f".{places}f")

    # STEP 4: Check arrival lag
    event_time = _parse_utc(event["event_time_utc"])
    ingest_time = _parse_utc(event["ingest_time_utc"])

    lag_seconds = (ingest_time - event_time).total_seconds()

    if lag_seconds > int(contract["late_limit_seconds"]):
        return {
            "score": score_str,
            "route": "HOLD",
            "reason": "LATE_FOR_ACTION"
        }

    # STEP 5: Compare threshold
    threshold_decimal = Decimal(str(threshold))

    if score >= threshold_decimal:
        return {
            "score": score_str,
            "route": "ALERT",
            "reason": "THRESHOLD"
        }

    return {
        "score": score_str,
        "route": "NORMAL",
        "reason": "BELOW_THRESHOLD"
    }




def evaluate(predictions: list[dict], labels: dict[str, int], contract: dict) -> dict:
    """Compute evaluation metrics and business proxy cost."""

    # STEP 1: Validate prediction IDs
    record_ids = [p.get("record_id") for p in predictions]

    if any(record_id is None for record_id in record_ids):
        raise ValueError("Missing record_id")

    if len(record_ids) != len(set(record_ids)):
        raise ValueError("Duplicate record_id in predictions")

    # STEP 2: Validate labels match predictions 1-to-1
    if set(record_ids) != set(labels.keys()):
        raise ValueError("Prediction IDs and label IDs do not match")

    if any(
        isinstance(value, bool) or value not in (0, 1)
        for value in labels.values()
    ):
        raise ValueError("Labels must be 0 or 1")

    # STEP 3: Initialize confusion matrix
    tp = 0
    fp = 0
    tn = 0
    fn = 0

    alerts = 0
    hold = 0
    held_positive = 0

    # STEP 4: Evaluate each prediction
    for pred in predictions:

        record_id = pred["record_id"]
        route = pred["route"]
        actual = labels[record_id]

        if route == "HOLD":
            hold += 1

            if actual == 1:
                held_positive += 1

        elif route == "ALERT":
            alerts += 1

            if actual == 1:
                tp += 1
            else:
                fp += 1

        elif route == "NORMAL":

            if actual == 1:
                fn += 1
            else:
                tn += 1

        else:
            raise ValueError(f"Invalid route: {route}")

    # STEP 5: Calculate totals
    n = len(predictions)
    eligible = n - hold
    positive_total = sum(labels.values())

    # STEP 6: Calculate metrics
    def ratio(numerator, denominator):
        if denominator == 0:
            return None
        return numerator / denominator

    precision = ratio(tp, tp + fp)

    recall = ratio(tp, tp + fn)

    f1 = ratio(
        2 * tp,
        2 * tp + fp + fn
    )

    coverage = ratio(eligible, n)

    end_to_end_recall = ratio(
        tp,
        positive_total
    )

    # STEP 7: Calculate business cost
    weights = contract["cost_units"]

    cost_units = (
        int(weights["false_negative"]) * fn
        + int(weights["false_positive"]) * fp
        + int(weights["alert_review"]) * alerts
        + int(weights["hold_review"]) * hold
    )

    cost = cost_units / int(contract["cost_display_divisor"])

    # STEP 8: Return all 17 required metrics
    return {
        "n": n,
        "eligible": eligible,
        "hold": hold,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "alerts": alerts,
        "positive_total": positive_total,
        "held_positive": held_positive,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "coverage": coverage,
        "end_to_end_recall": end_to_end_recall,
        "cost_units": cost_units,
        "cost": cost
    }



def make_action_key(team_id: str, event: dict, policy_id: str) -> str:

    # Tao danh sach cac thanh phan dinh danh su kien
    key_data = [
        team_id,
        event["source_object"],
        int(event["source_row"]),
        event["source_sha256"],
        event["record_id"],
        policy_id
    ]

    # Chuyen thanh chuoi JSON theo dung quy dinh
    key_json = json.dumps(
        key_data,
        ensure_ascii=False,
        separators=(",", ":")
    )

    # Ma hoa SHA-256 tu chuoi JSON
    action_key = hashlib.sha256(
        key_json.encode("utf-8")
    ).hexdigest()

    return action_key
