import json
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin

import requests
from bs4 import BeautifulSoup

MSI_URL = "https://navcen.uscg.gov/msi"
RAW_DIR = Path("data/raw")
MERGED_PATH = Path("data/lnm_polygons.geojson")

# Set to False if you also want Point and Line LNM layers
POLYGONS_ONLY = True

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USCG-LNM-Map-Sync/1.0; +https://github.com)"
}


def discover_geojson_links() -> list[tuple[str, str, str]]:
    resp = requests.get(MSI_URL, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    links = []
    seen = set()
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href.lower().endswith(".geojson"):
            continue

        full_url = urljoin(MSI_URL, href)
        url_filename = unquote(full_url.split("/")[-1])
        label = a.get_text(" ", strip=True) or url_filename

        # Skip Light List files
        if "light list" in label.lower() or url_filename.lower().startswith("lightlist"):
            continue

        # Check the visible link text (e.g. "Safety Zones Polygon 1.geojson")
        if POLYGONS_ONLY and "polygon" not in label.lower() and "polygon" not in url_filename.lower():
            continue

        if full_url not in seen:
            seen.add(full_url)
            links.append((label, url_filename, full_url))

    print(f"Discovered {len(links)} matching GeoJSON links on {MSI_URL}")
    return sorted(links, key=lambda x: x[0])


def sanitize_filename(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", name).strip("_")


def sync_files():
    links = discover_geojson_links()
    fetched_raw = {}
    source_files = []
    features = []

    for label, url_filename, url in links:
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            if r.status_code == 404:
                print(f"Skipping 404 (inactive): {label} ({url_filename})")
                continue
            r.raise_for_status()
            data = r.json()
        except Exception as exc:
            print(f"Skipping {label} due to error: {exc}")
            continue

        if data.get("type") != "FeatureCollection":
            continue

        fetched_raw[sanitize_filename(url_filename)] = data
        source_files.append(label)

        layer_name = re.sub(r"\.geojson$", "", label, flags=re.IGNORECASE)
        for feat in data.get("features", []):
            feat.setdefault("properties", {})["uscg_layer"] = layer_name
            features.append(feat)

    if not source_files:
        print("No valid GeoJSON files retrieved; keeping existing data.")
        return

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for existing in RAW_DIR.glob("*.geojson"):
        if existing.name not in fetched_raw:
            existing.unlink()

    for safe_name, data in fetched_raw.items():
        (RAW_DIR / safe_name).write_text(
            json.dumps(data, indent=2, sort_keys=True), encoding="utf-8"
        )

    if MERGED_PATH.exists():
        try:
            old_data = json.loads(MERGED_PATH.read_text(encoding="utf-8"))
            if old_data.get("features") == features:
                print("No feature changes detected; skipping merged file update.")
                return
        except Exception:
            pass

    merged = {
        "type": "FeatureCollection",
        "metadata": {
            "updated_utc": datetime.now(timezone.utc).isoformat(),
            "source_files": source_files,
        },
        "features": features,
    }
    MERGED_PATH.write_text(json.dumps(merged, sort_keys=True), encoding="utf-8")
    print(f"Synced {len(source_files)} files ({len(features)} features).")


if __name__ == "__main__":
    sync_files()
