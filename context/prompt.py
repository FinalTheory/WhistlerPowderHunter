import json
from datetime import datetime

import requests

from context.constant import INIT_PROMPT_PATH, PRODUCT_META, TASK_PROMPT_PATH, TIME_ZONE
from context.inventory import DataInventory
from context.util import log
from context.whistler import (
    fetch_lift_history,
    fetch_live_snow,
    fetch_operations,
    fetch_rwdi_forecast,
    fetch_sensor_data,
)


def build_task_prompt(model_data: DataInventory) -> str:
    with TASK_PROMPT_PATH.open("r", encoding="utf-8") as prompt_file:
        return (
            prompt_file.read()
            .replace("{{PRODUCT_META}}", str(PRODUCT_META))
            .replace("{{MODEL_DATA}}", json.dumps(model_data))
        )


def build_router_body() -> str:
    local_now = datetime.now(TIME_ZONE)
    return f"""

======

Reference date: today in Whistler is {local_now:%Y-%m-%d}. The current local hour began at {local_now:%H}:00.
Use Whistler local time (America/Vancouver, UTC{local_now:%z}) for all decision windows and
time labels. Use the stated offset when converting UTC; refer to local times as Whistler time.
Snow/lift history includes today and the previous local days.
All tactical decisions should be made for the next 2 local days after this reference date.

Now, we can start with given RWDI forecast information:

{fetch_rwdi_forecast()}

Here are forecast images from Avalanche Canada.
"""


def build_router_prompt() -> str:
    try:
        updates = fetch_operations("live")
    except (requests.RequestException, ValueError) as exc:
        log(f"Live WBOPS unavailable: {exc}")
        updates = []
    try:
        live_snow = fetch_live_snow()
        log(f"Live snow: {json.dumps(live_snow)}")
    except (requests.RequestException, ValueError) as exc:
        log(f"Live snow unavailable, retaining daily history: {exc}")
        live_snow = None
    history = fetch_lift_history()
    sensors = fetch_sensor_data()
    snow_dates = [day["day"] for day in history if day["snow_report"] != "Unavailable"]
    counts = {station: len(readings) for station, readings in sensors.items()}
    log(f"Observations: snow dates={snow_dates}, station samples={counts}")
    return (
        INIT_PROMPT_PATH.read_text(encoding="utf-8")
        .replace("{{LIVE_SNOW}}", json.dumps(live_snow))
        .replace("{{LIFT_HISTORY}}", str(history))
        .replace("{{OPERATIONS}}", json.dumps(updates, ensure_ascii=False))
        .replace("{{SENSOR_DATA}}", str(sensors))
    )
