import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

from context.constant import VIEWER_TEMPLATE
from context.model import MODEL_GROUPS, MODELS, ModelConfig
from context.util import hours_between


DataInventory = dict[str, dict[str, dict[str, list[str]]]]


def current_images(model: ModelConfig, data_root: Path) -> List[Path]:
    # Exclude stale runs and any file outside the manifest selected for this forecast.
    plan = model.get_cached_plan()
    if not plan:
        return []
    paths = [model.dest_path(data_root, run, stamp) for stamp, _, run in plan.tasks]
    return [path for path in paths if path.is_file()]


def build_model_payload(model: ModelConfig, data_root: Path) -> Optional[Dict[str, object]]:
    images = current_images(model, data_root)
    if not images:
        return None
    frames = [
        {"timestamp": path.stem, "url": "data/" + path.relative_to(data_root).as_posix()}
        for path in images
    ]
    return {
        "id": model.id,
        "name": model.name,
        "run": model.get_cached_plan().run_hour,
        "frames": frames,
        "min_timestamp": min(f["timestamp"] for f in frames),
        "max_timestamp": max(f["timestamp"] for f in frames),
        "hide": getattr(model, "hide", False),
    }


def build_groups_payload(data_root: Path) -> List[Dict[str, object]]:
    groups_payload: List[Dict[str, object]] = []
    for group in MODEL_GROUPS:
        models_payload = [payload for model in group.models if (payload := build_model_payload(model, data_root))]
        if not models_payload:
            continue
        group_min_ts = min(m["min_timestamp"] for m in models_payload)
        group_max_ts = max(m["max_timestamp"] for m in models_payload)
        common: Optional[set[str]] = None
        for model in models_payload:
            ts_set = {frame["timestamp"] for frame in model.get("frames", [])}
            common = ts_set if common is None else common & ts_set
            if common is not None and not common:
                break
        groups_payload.append(
            {
                "name": group.name,
                "models": models_payload,
                "min_timestamp": group_min_ts,
                "max_timestamp": group_max_ts,
                "span_hours": hours_between(group_min_ts, group_max_ts),
                "start_timestamp": min(common) if common else group_min_ts,
            }
        )
    return groups_payload


def build_data_inventory(data_root: Path) -> DataInventory:
    inventory: DataInventory = {}
    for model in MODELS:
        images = current_images(model, data_root)
        if images:
            run = model.get_cached_plan().run_hour
            inventory.setdefault(model.name, {}).setdefault(run, {})[model.product_dir] = [
                path.name for path in images
            ]
    return inventory


def sanitize_synopsis(fragment: str) -> str:
    soup = BeautifulSoup(fragment, "html.parser")
    for tag in soup.find_all(["script", "style", "svg", "math", "template"]):
        tag.decompose()

    allowed_tags = {
        "p", "h2", "h3", "h4", "ul", "ol", "li", "strong", "em", "b", "i", "br", "hr", "blockquote",
        "table", "caption", "thead", "tbody", "tfoot", "tr", "th", "td",
    }
    for tag in soup.find_all(True):
        if tag.name in allowed_tags:
            tag.attrs.clear()
        else:
            tag.unwrap()
    return str(soup)


def render_viewer_html(
    groups_payload: List[Dict[str, object]],
    synopsis: Dict[str, str],
    generated_at: str,
    archive_json: str,
    output_path: Path,
) -> Path:
    template = VIEWER_TEMPLATE.read_text(encoding="utf-8")
    rendered = template.replace("{{ groups_json|safe }}", json.dumps(groups_payload))
    rendered = rendered.replace("{{ synopsis_text_zh|safe }}", sanitize_synopsis(synopsis.get("zh", "NO Chinese Data")))
    rendered = rendered.replace("{{ synopsis_text_en|safe }}", sanitize_synopsis(synopsis.get("en", "NO DATA")))
    rendered = rendered.replace("{{ generated_at|safe }}", generated_at)
    return publish_html(output_path, rendered.replace("{{ archive_json }}", archive_json))


def publish_html(output_path: Path, rendered: str) -> Path:
    with NamedTemporaryFile(dir=output_path.parent, encoding="utf-8", mode="w", delete=False) as temporary:
        temporary.write(rendered)
        temporary.flush()
        temp_path = Path(temporary.name)
        temp_path.chmod(0o644)
    temp_path.replace(output_path)
    return output_path
