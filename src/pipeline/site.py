"""Gold charts -> a static GitHub Pages site.

No backend: this copies each already-built data/gold/<wiki>/<name>.json
into results/site/data/<wiki>/ (and an optional archived monthly result directory),
translating field titles and a few known data values per site_content.yaml on
the way, then renders site_template.html (Jinja2). The archive gets one page
per month; charts embed client-side with vega-embed (CDN, no bundler, see
pipeline/charts.py). Doesn't touch Spark -- run after `build-gold`, not
instead of it.

Three layers, kept separate on purpose:
  - site_content.yaml (repo root): all page/chart text -- titles,
    summaries, caveats, wiki labels, field/value translations. Add a
    question's caption or fix a typo here; it names no Spark table, no
    silver/gold path, nothing about how the numbers were produced.
  - site_template.html: the HTML shell (Jinja2). Change layout/styling
    here without touching Python.
  - this module: orchestration only -- reads gold/*.json + site_content.yaml,
    applies the chart-legibility transforms below (faceting, translation),
    and renders the template. No chart prose or HTML lives in this file.

Color: a validated 8-hue categorical palette (ordered, never cycled --
see the project's dataviz conventions), kept here rather than in the
content config since it's a design-system/engineering parameter, not
page text. A color-encoded field with more than 8 distinct values can't
fit it without hues repeating indistinguishably, so `_facet_if_crowded`
turns those charts (Q1/Q1b's 15 categories, Q3's 10 pages) into small
multiples instead -- one subplot per value, no legend needed, and it
also fixes long category names getting clipped by a crowded legend.
"""
import json
import shutil
from pathlib import Path

import yaml
from jinja2 import Template

from config import Config, load_config

from .storage import REPO_ROOT

SITE_DIR = REPO_ROOT / "results" / "site"
GOLD_DIR = REPO_ROOT / "data" / "gold"
CONTENT_PATH = REPO_ROOT / "site_content.yaml"
TEMPLATE_PATH = Path(__file__).parent / "site_template.html"

VEGA_CDN = [
    "https://cdn.jsdelivr.net/npm/vega@5",
    "https://cdn.jsdelivr.net/npm/vega-lite@5",
    "https://cdn.jsdelivr.net/npm/vega-embed@6",
]

# 8 fixed hues, light/dark steps of the same palette -- order is the
# colorblind-safety mechanism, never cycle past it (see dataviz skill's
# palette.md). Charts with more distinct categories than this are faceted
# instead, below.
PALETTE_LIGHT = [
    "#2a78d6", "#eb6834", "#1baf7a", "#eda100",
    "#e87ba4", "#008300", "#4a3aa7", "#e34948",
]
PALETTE_DARK = [
    "#3987e5", "#d95926", "#199e70", "#c98500",
    "#d55181", "#008300", "#9085e9", "#e66767",
]
MAX_CATEGORICAL = len(PALETTE_LIGHT)
# Vega-Lite renders a fixed pixel size, not a responsive one -- sized so
# FACET_COLUMNS * (FACET_WIDTH + axis/title chrome) stays under the
# .chart-card's ~820px inner width even for q1's wide "20,000,000"-style
# y-axis labels. Measured overflow at columns=4/width=150 (~1150px
# rendered): shrink the knobs, don't just rely on the CSS overflow fallback.
FACET_COLUMNS = 3
FACET_WIDTH = 130
FACET_HEIGHT = 100
WIDE_CHARTS = {"q4_length_revisions", "q4b_length_no_mainpage"}
WIDE_CHART_WIDTH = 500
THREE_HOUR_TICKS = list(range(0, 24, 3))

VEGA_CONFIG_LIGHT = {
    "background": "#fcfcfb",
    "mark": {"color": PALETTE_LIGHT[0]},
    "range": {"category": PALETTE_LIGHT},
    "axis": {
        "labelColor": "#52514e", "titleColor": "#0b0b0b",
        "domainColor": "#c3c2b7", "tickColor": "#c3c2b7", "gridColor": "#e1e0d9",
        "labelLimit": 500,
    },
    "legend": {"labelColor": "#52514e", "titleColor": "#0b0b0b", "labelLimit": 500},
    "header": {"labelColor": "#0b0b0b", "titleColor": "#0b0b0b", "labelLimit": 500},
    "title": {"color": "#0b0b0b"},
    "view": {"stroke": "transparent"},
}
VEGA_CONFIG_DARK = {
    "background": "#1a1a19",
    "mark": {"color": PALETTE_DARK[0]},
    "range": {"category": PALETTE_DARK},
    "axis": {
        "labelColor": "#c3c2b7", "titleColor": "#ffffff",
        "domainColor": "#383835", "tickColor": "#383835", "gridColor": "#2c2c2a",
        "labelLimit": 500,
    },
    "legend": {"labelColor": "#c3c2b7", "titleColor": "#ffffff", "labelLimit": 500},
    "header": {"labelColor": "#ffffff", "titleColor": "#ffffff", "labelLimit": 500},
    "title": {"color": "#ffffff"},
    "view": {"stroke": "transparent"},
}


def _profiles() -> dict[str, Config]:
    """Every config*.yaml at the repo root, keyed by the wiki it names --
    gives each gold/<wiki> directory a window to caption itself with
    without hardcoding wiki/date facts here."""
    return {
        config.wiki: config
        for config in (load_config(path) for path in sorted(REPO_ROOT.glob("config*.yaml")))
    }


def _translate_spec(spec: dict, field_titles: dict, value_translations: dict) -> dict:
    """English field names/titles and a few English data values ->
    whatever site_content.yaml says, for display only."""
    spec = dict(spec)
    spec.pop("title", None)  # the HTML card's own <h3> carries the title

    encoding = dict(spec.get("encoding", {}))
    for name, channel in encoding.items():
        if name == "tooltip":
            continue
        channel = dict(channel)
        field = channel.get("field")
        if field in field_titles:
            channel["title"] = field_titles[field]
        if field in value_translations and "sort" in channel:
            channel["sort"] = [value_translations[field].get(v, v) for v in channel["sort"]]
        encoding[name] = channel
    if "tooltip" in encoding:
        encoding["tooltip"] = [
            {**entry, "title": field_titles[entry["field"]]}
            if entry.get("field") in field_titles else entry
            for entry in encoding["tooltip"]
        ]
    spec["encoding"] = encoding

    values = []
    for row in spec["data"]["values"]:
        row = dict(row)
        for field, mapping in value_translations.items():
            if field in row:
                row[field] = mapping.get(row[field], row[field])
        if "is_weekend" in row:
            row["is_weekend"] = "Да" if row["is_weekend"] else "Нет"
        values.append(row)
    spec["data"] = {"values": values}

    return spec


def _facet_if_crowded(spec: dict) -> dict:
    """A color-encoded field with more than MAX_CATEGORICAL distinct values
    can't fit the fixed 8-hue palette without colors repeating
    indistinguishably (Q1/Q1b's ~15 categories, Q3's 10 pages) -- fold it
    into small multiples instead: one subplot per value, single series each
    so no legend is needed, and no long category name fighting a legend
    for space either."""
    color = spec.get("encoding", {}).get("color")
    if not color or "field" not in color:
        return spec
    field = color["field"]
    distinct = sorted({row[field] for row in spec["data"]["values"] if field in row})
    if len(distinct) <= MAX_CATEGORICAL:
        return spec

    inner_encoding = {k: v for k, v in spec["encoding"].items() if k != "color"}
    faceted = {
        "$schema": spec["$schema"],
        "data": spec["data"],
        "facet": {"field": field, "type": "nominal", "sort": distinct},
        "columns": FACET_COLUMNS,
        "resolve": {"scale": {"y": "independent"}},
        "spec": {
            "width": FACET_WIDTH, "height": FACET_HEIGHT,
            "mark": spec["mark"], "encoding": inner_encoding,
        },
    }
    if color.get("title"):
        faceted["facet"]["title"] = color["title"]
    return faceted


def _widen_chart(spec: dict, name: str) -> dict:
    """Give Q4's four length buckets enough horizontal room to compare."""
    if name not in WIDE_CHARTS:
        return spec
    spec = dict(spec)
    spec["width"] = WIDE_CHART_WIDTH
    return spec


def _format_q1_hour_axis(spec: dict, name: str) -> dict:
    """Avoid overlapping Q1 hour labels without dropping hourly marks."""
    if name not in {"q1_topic_time", "q1b_topic_time_filtered"}:
        return spec
    spec = dict(spec)
    encoding = dict(spec["encoding"])
    x = dict(encoding["x"])
    x["axis"] = {
        "values": THREE_HOUR_TICKS,
        "labelExpr": "datum.value < 10 ? '0' + datum.value + ':00' : datum.value + ':00'",
    }
    encoding["x"] = x
    spec["encoding"] = encoding
    return spec


def _monthly_sections(content: dict, field_titles: dict, value_translations: dict) -> dict | None:
    """Copy an optional, self-contained monthly archive into the site.

    Monthly runs are archived outside data/gold because their source window is
    no longer the active config. The archive is still Vega-Lite output, so it
    goes through the same display transforms as current gold charts.
    """
    archive = content.get("monthly_archive")
    if not archive:
        return None

    source_dir = REPO_ROOT / archive["source_dir"]
    if not source_dir.exists():
        return None

    questions = content.get("questions", {})
    captions = archive.get("captions", {})
    expected_charts = len(questions)
    months = []
    for month_dir in sorted((path for path in source_dir.iterdir() if path.is_dir()), reverse=True):
        charts = []
        for src in sorted(month_dir.glob("*.json")):
            spec = json.loads(src.read_text())
            spec = _translate_spec(spec, field_titles, value_translations)
            spec = _facet_if_crowded(_format_q1_hour_axis(spec, src.stem))
            spec = _widen_chart(spec, src.stem)
            destination = SITE_DIR / "data" / "monthly" / month_dir.name / src.name
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(json.dumps(spec))

            name = src.stem
            text = questions.get(name, {})
            chart_id = f"chart-monthly-{month_dir.name}-{name}"
            charts.append({
                "id": chart_id,
                "title": text.get("title", name),
                "short": text.get("short", name),
                "summary": text.get("summary", ""),
                "caption": captions.get(month_dir.name, {}).get(name, ""),
                "caveat": text.get("caveat", ""),
                "url": f"data/monthly/{month_dir.name}/{src.name}",
            })

        if charts:
            months.append({
                "id": month_dir.name,
                "label": month_dir.name,
                "chart_count": len(charts),
                "expected_charts": expected_charts,
                "charts": charts,
            })

    return {**archive, "months": months}


def build() -> None:
    if SITE_DIR.exists():
        shutil.rmtree(SITE_DIR)
    (SITE_DIR / "data").mkdir(parents=True)

    if not GOLD_DIR.exists():
        raise FileNotFoundError(f"no gold output under {GOLD_DIR} -- run build-gold first")
    wikis = sorted(p.name for p in GOLD_DIR.iterdir() if p.is_dir())
    if not wikis:
        raise FileNotFoundError(f"no gold output under {GOLD_DIR} -- run build-gold first")

    content = yaml.safe_load(CONTENT_PATH.read_text())
    field_titles = content.get("field_titles", {})
    value_translations = content.get("value_translations", {})
    wiki_labels = content.get("wiki_labels", {})
    questions = content.get("questions", {})

    profiles = _profiles()
    sections = []
    for wiki in wikis:
        wiki_dir = SITE_DIR / "data" / wiki
        wiki_dir.mkdir(parents=True)
        config = profiles.get(wiki)
        window = f"{config.date_range.start} .. {config.date_range.end}" if config else "unknown"

        charts = []
        for src in sorted((GOLD_DIR / wiki).glob("*.json")):
            spec = json.loads(src.read_text())
            spec = _translate_spec(spec, field_titles, value_translations)
            spec = _facet_if_crowded(_format_q1_hour_axis(spec, src.stem))
            spec = _widen_chart(spec, src.stem)
            (wiki_dir / src.name).write_text(json.dumps(spec))

            name = src.stem
            text = questions.get(name, {})
            chart_id = f"chart-{wiki}-{name}"
            charts.append({
                "id": chart_id,
                "title": text.get("title", name),
                "short": text.get("short", name),
                "summary": text.get("summary", ""),
                "caveat": text.get("caveat", ""),
                "file_name": src.name,
            })

        sections.append({
            "id": wiki, "label": wiki_labels.get(wiki, wiki), "window": window, "charts": charts,
        })

    monthly_archive = _monthly_sections(content, field_titles, value_translations)
    navigation_months = monthly_archive["months"] if monthly_archive else []

    # Weekly charts are separate pages, leaving the root page for the project
    # overview rather than making visitors scroll through a report to find it.
    wiki_paths = {"en": "enwiki", "simple": "simplewiki"}
    for section in sections:
        output_name = wiki_paths.get(section["id"], section["id"])
        weekly_page = {
            **content["page"],
            "title": f"{section['label']} | {content['page']['title']}",
            "heading": section["label"],
            "intro_html": "",
            "project": None,
            "back_href": "../",
            "back_label": "О проекте",
            "root_prefix": "../",
            "enwiki_href": "./" if section["id"] == "en" else "../enwiki/",
            "simplewiki_href": "./" if section["id"] == "simple" else "../simplewiki/",
            "period": section["window"],
            "questions": section["charts"],
        }
        weekly_specs = [
            {"id": chart["id"], "url": f"../data/{section['id']}/{chart['file_name']}"}
            for chart in section["charts"]
        ]
        output_dir = SITE_DIR / output_name
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "index.html").write_text(Template(TEMPLATE_PATH.read_text()).render(
            page=weekly_page,
            sections=[section],
            monthly_archive=None,
            navigation_months=navigation_months,
            vega_cdn=VEGA_CDN,
            specs_json=json.dumps(weekly_specs),
            light_config_json=json.dumps(VEGA_CONFIG_LIGHT),
            dark_config_json=json.dumps(VEGA_CONFIG_DARK),
        ))

    if monthly_archive:
        for month in monthly_archive["months"]:
            month_sections = [{
                "id": month["id"],
                "label": f"Английская Википедия, {month['label']}",
                "window": f"{month['label']} (UTC)",
                "charts": month["charts"],
            }]
            month_specs = [
                {"id": chart["id"], "url": f"../../{chart['url']}"}
                for chart in month["charts"]
            ]
            month_page = {
                **content["page"],
                "title": f"{month['label']} | {content['page']['title']}",
                "heading": f"Английская Википедия: {month['label']}",
                "intro_html": "Архив результатов Spark-пайплайна по открытым дампам Wikimedia.",
                "project": None,
                "back_href": "../../",
                "back_label": "Все результаты",
                "root_prefix": "../../",
                "enwiki_href": "../../enwiki/",
                "simplewiki_href": "../../simplewiki/",
                "period": f"{month['label']} (UTC)",
                "questions": month["charts"],
            }
            output_dir = SITE_DIR / "monthly" / month["id"]
            output_dir.mkdir(parents=True, exist_ok=True)
            (output_dir / "index.html").write_text(Template(TEMPLATE_PATH.read_text()).render(
                page=month_page,
                sections=month_sections,
                monthly_archive=None,
                navigation_months=navigation_months,
                vega_cdn=VEGA_CDN,
                specs_json=json.dumps(month_specs),
                light_config_json=json.dumps(VEGA_CONFIG_LIGHT),
                dark_config_json=json.dumps(VEGA_CONFIG_DARK),
            ))

    html = Template(TEMPLATE_PATH.read_text()).render(
        page={
            **content["page"],
            "root_prefix": "",
            "enwiki_href": "enwiki/",
            "simplewiki_href": "simplewiki/",
        },
        sections=[],
        monthly_archive=None,
        navigation_months=navigation_months,
        vega_cdn=VEGA_CDN,
        specs_json="[]",
        light_config_json=json.dumps(VEGA_CONFIG_LIGHT),
        dark_config_json=json.dumps(VEGA_CONFIG_DARK),
    )
    (SITE_DIR / "index.html").write_text(html)
