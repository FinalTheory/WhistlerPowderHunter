import json
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from context.archive import archive_json, archive_report, publish_forecast_api
from context.arrival import arrival_html, insert_arrival, regular_arrivals
from context.constant import TIME_ZONE
from context.pipeline import FINAL_REPORT_SCHEMA, TASK_OUTPUT_SCHEMA


TODAY = date(2026, 12, 28)
GO = dict(decision="GO", fresh_low_cm=0, fresh_high_cm=0, carryover_cm=0,
          sunny_morning=False, precip_freezing_level_m=None, road_snow_observed=False)
NO = dict(GO, decision="NO_GO")


def plan(**changes):
    return regular_arrivals(TODAY, {"tomorrow": dict(GO, **changes)})[0]


class ArrivalTests(unittest.TestCase):
    def test_lookup(self):
        for cm, cloudy, sunny in [(0,60,60), (10,60,75), (20,75,90), (30,75,90), (31,90,90)]:
            for clear, expected in [(False, cloudy), (True, sunny)]:
                self.assertEqual(plan(carryover_cm=cm, sunny_morning=clear)["minutes_early"], expected)
        self.assertEqual(plan(fresh_low_cm=10, fresh_high_cm=22, carryover_cm=1)["minutes_early"], 75)
        self.assertEqual(plan(fresh_low_cm=10, fresh_high_cm=22)["minutes_early"], 60)
        self.assertEqual(plan(fresh_low_cm=None, carryover_cm=35)["minutes_early"], 90)

    def test_distinguish_unknown_carry_from_missing_forecast(self):
        self.assertIn("未计入提前量", arrival_html([plan(carryover_cm=None)], "zh"))
        self.assertIn("雪量资料不全", arrival_html([plan(fresh_low_cm=None)], "zh"))
        self.assertNotIn("未计入提前量", arrival_html([plan(carryover_cm=0)], "zh"))

    def test_road_cap(self):
        for cm, buffer, arrival in [(10,20,"07:40"), (20,15,"07:30"), (31,0,"07:30")]:
            result = plan(decision="GO_WITH_RISK", carryover_cm=cm, precip_freezing_level_m=600)
            self.assertEqual((result["road_buffer_minutes"], result["arrival"]), (buffer, arrival))
            self.assertIn("99", arrival_html([result], "zh"))
        self.assertEqual(plan(precip_freezing_level_m=601)["minutes_early"], 60)
        self.assertEqual(plan(road_snow_observed=True)["minutes_early"], 80)

    def test_schedule(self):
        inputs = {"tomorrow": GO}
        for issue_day, target in [(11, "08:00"), (12, "07:30")]:
            plans = regular_arrivals(date(2027, 2, issue_day), inputs)
            self.assertEqual([p["arrival"] for p in plans], [target])
        self.assertIsNone(regular_arrivals(date(2027, 5, 16), inputs)[0]["arrival"])

    def test_only_tomorrow_controls_arrivals(self):
        for schema in (TASK_OUTPUT_SCHEMA, FINAL_REPORT_SCHEMA):
            arrival = schema["properties"]["arrival_inputs"]
            self.assertEqual(arrival["required"], ["tomorrow"])
            self.assertEqual(list(arrival["properties"]), ["tomorrow"])
            self.assertFalse(arrival["additionalProperties"])
        self.assertEqual(regular_arrivals(TODAY, {"tomorrow": NO, "day_after_tomorrow": GO}), [])
        plans = regular_arrivals(TODAY, {"tomorrow": GO, "day_after_tomorrow": GO})
        self.assertEqual([p["date"] for p in plans], ["2026-12-29"])

    def test_drive_hint_once_per_report(self):
        plans = regular_arrivals(TODAY, {"tomorrow": GO})
        for lang, midnight in (("zh", "午夜"), ("en", "midnight")):
            html = arrival_html(plans, lang)
            self.assertEqual(html.count("Google Maps"), 1)
            self.assertIn(midnight, html)
            self.assertEqual(arrival_html([], lang), "")

    def test_arrival_between_conclusions_and_details(self):
        intro = "<h2>TL; DR</h2><p>GO</p><p>Visibility risk</p>"
        details = "<h3>Details</h3><p>Forecast</p>"
        plans = [plan()]
        for lang in ("en", "zh"):
            block = arrival_html(plans, lang)
            self.assertEqual(insert_arrival(intro + details, plans, lang), intro + block + details)
            self.assertEqual(insert_arrival(intro, plans, lang), intro + block)
            self.assertEqual(insert_arrival(intro + details, [], lang), intro + details)

    def test_static_feed(self):
        for schema in (TASK_OUTPUT_SCHEMA, FINAL_REPORT_SCHEMA):
            self.assertIn("arrival_inputs", schema["required"])
        plans = regular_arrivals(TODAY, {"tomorrow": GO})
        with TemporaryDirectory() as directory:
            out = Path(directory)
            summary = {lang: arrival_html(plans, lang) for lang in ("en", "zh")}
            archive_report(out, datetime(2026, 12, 28, 10, tzinfo=TIME_ZONE), summary, plans)
            publish_forecast_api(out, archive_json(out / "archive", TODAY))
            report = json.loads((out / "api/forecast.json").read_text())["reports"][0]
            self.assertEqual(report["arrivals"], plans)
            for body in report["summary_text"].values():
                self.assertIn("Google Maps", body)
                self.assertIn("2026-12-29", body)
                self.assertNotIn("2026-12-30", body)
