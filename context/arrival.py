"""Whistler local arrival planning. First Tracks needs its own upload policy."""
from datetime import date, datetime, time, timedelta

from bs4 import BeautifulSoup

from context.util import log


CM = {"type": ["number", "null"], "minimum": 0}
FIELDS = {
    "decision": {"type": "string", "enum": ["GO", "GO_WITH_RISK", "NO_GO"]},
    "fresh_low_cm": CM,
    "fresh_high_cm": CM,
    "carryover_cm": CM,
    "sunny_morning": {"type": "boolean"},
    "precip_freezing_level_m": {"type": ["number", "null"]},
    "road_snow_observed": {"type": "boolean"},
}
DAY_SCHEMA = {
    "type": "object", "properties": FIELDS, "required": list(FIELDS),
    "additionalProperties": False,
}
ARRIVAL_SCHEMA = {
    "type": "object", "properties": {"tomorrow": DAY_SCHEMA},
    "required": ["tomorrow"], "additionalProperties": False,
}

# Regular base lifts only, inclusive dates through Blackcomb closing day.
# https://www.whistlerblackcomb.com/explore-the-resort/about-the-resort/hours-of-operation.aspx
REGULAR_HOURS = (
    (date(2026, 11, 20), date(2027, 2, 12), time(9)),
    (date(2027, 2, 13), date(2027, 5, 16), time(8, 30)),
)


def regular_arrivals(today: date, inputs: dict) -> list[dict]:
    facts = inputs["tomorrow"]
    if facts["decision"] not in ("GO", "GO_WITH_RISK"):
        return []

    day = today + timedelta(days=1)
    low, high = facts["fresh_low_cm"], facts["fresh_high_cm"]
    carry = facts["carryover_cm"]
    missing_fresh = low is None or high is None or low > high
    incomplete = missing_fresh or carry is None
    if missing_fresh:
        fresh = 0
    else:
        fresh = low + 0.75 * (high - low)
    if incomplete:
        log(f"Arrival {day}: incomplete powder estimate, using known amounts only")
    powder = fresh + (carry or 0)
    base = 90 if powder > 30 else 75 if powder >= 20 else 60
    if facts["sunny_morning"] and powder >= 10:
        base = min(90, base + 15)
    level = facts["precip_freezing_level_m"]
    snow_risk = facts["road_snow_observed"] or (level is not None and level <= 600)
    lead_minutes = min(90, base + (20 if snow_risk else 0))
    opening = next((t for start, end, t in REGULAR_HOURS if start <= day <= end), None)
    arrival = datetime.combine(day, opening) - timedelta(minutes=lead_minutes) if opening else None
    return [{
        "mode": "regular", "date": day.isoformat(), "decision": facts["decision"],
        "opening": opening.strftime("%H:%M") if opening else None,
        "arrival": arrival.strftime("%H:%M") if arrival else None,
        "minutes_early": lead_minutes, "road_buffer_minutes": lead_minutes - base,
        "road_snow_risk": snow_risk, "incomplete_snow_estimate": incomplete,
        "carryover_only_unknown": carry is None and not missing_fresh,
    }]


def arrival_html(plans: list[dict], lang: str) -> str:
    zh = lang == "zh"
    rows = []
    for plan in plans:
        minutes = plan["minutes_early"]
        target = f"提前 {minutes} 分钟抵达" if zh else f"Arrive {minutes} min early"
        if plan["arrival"]:
            arrival, opening = plan["arrival"], plan["opening"]
            target = (f"{arrival} 抵达（{opening} 开门，提前 {minutes} 分钟）" if zh
                      else f"Arrive by {arrival} ({minutes} min before {opening} opening)")
        notes = []
        if plan["road_snow_risk"]:
            notes.append("Squamish 以北 99 号公路可能积雪" if zh else "Possible snow on Hwy 99 north of Squamish")
            buffer = plan["road_buffer_minutes"]
            if buffer:
                notes.append(f"已含 {buffer} 分钟路况缓冲" if zh else f"includes {buffer} min for roads")
            if minutes == 90:
                notes.append("已达 90 分钟上限" if zh else "90 min cap reached")
        if plan.get("carryover_only_unknown"):
            notes.append("留存粉雪量难以估计，未计入提前量" if zh else
                         "uncertain carry-over depth excluded from the timing estimate")
        elif plan["incomplete_snow_estimate"]:
            notes.append("雪量资料不全" if zh else "incomplete snow estimate")
        line = ("，" if zh else ", ").join([target, *notes]) + ("。" if zh else ".")
        rows.append(f"<p><strong>{plan['date']}</strong> {line}</p>")
    heading = "常规顶门 · 建议抵达时间" if zh else "Regular upload · Suggested arrival"
    hint = ("（在 Google Maps 将出发时间设为午夜，估算畅通时的车程，再从建议抵达时间倒推出发时间。）"
            if zh else
            "(Set departure to midnight in Google Maps to estimate the drive in light traffic, "
            "then subtract that duration from the suggested arrival time.)")
    return f"<h3>{heading}</h3>" + "".join(rows) + f"<p>{hint}</p>" if rows else ""


def insert_arrival(summary: str, plans: list[dict], lang: str) -> str:
    if not plans:
        return summary
    soup = BeautifulSoup(summary, "html.parser")
    headings = ["h2", "h3", "h4"]
    intro = soup.find(headings)
    details = intro.find_next(headings) if intro else None
    block = arrival_html(plans, lang)
    if not details:
        return summary + block
    details.insert_before(BeautifulSoup(block, "html.parser"))
    return str(soup)
