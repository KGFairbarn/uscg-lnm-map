import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin

import requests
from bs4 import BeautifulSoup

MSI_URL = "https://navcen.uscg.gov/msi"
NDBC_URL = "https://www.ndbc.noaa.gov/data/latest_obs/latest_obs.txt"

# Add or swap any USCG Sector BNM RSS feed URLs from navcen.uscg.gov/subscribe-email-rss-feeds
BNM_RSS_FEEDS = {
    "Sector Northern New England": "https://www.navcen.uscg.gov/rss/bnm-sector-northern-new-england",
    "Sector Boston": "https://www.navcen.uscg.gov/rss/bnm-sector-boston",
    "Sector New Orleans": "https://www.navcen.uscg.gov/rss/bnm-sector-new-orleans",
}

DATA_DIR = Path("data")
RAW_DIR = DATA_DIR / "raw"
POLYGONS_PATH = DATA_DIR / "lnm_polygons.geojson"
POINTS_LINES_PATH = DATA_DIR / "lnm_points_lines.geojson"
BUOYS_PATH = DATA_DIR / "ndbc_buoys.geojson"
BNM_PATH = DATA_DIR / "bnm_alerts.json"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USCG-USV-SA-Sync/2.0; +https://github.com)"
}


def sanitize_filename(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", name).strip("_")


def write_if_features_changed(path: Path, features: list, metadata: dict):
    if path.exists():
        try:
            old = json.loads(path.read_text(encoding="utf-8"))
            if old.get("features") == features:
                print(f"No feature changes for {path.name}; skipping.")
                return
        except Exception:
            pass
    payload = {"type": "FeatureCollection", "metadata": metadata, "features": features}
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    print(f"Wrote {path.name} ({len(features)} features).")


def sync_uscg_msi():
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

        # Skip full Light List (massive) and generic Buoys list
        low = label.lower()
        if "light list" in low or url_filename.lower().startswith("lightlist"):
            continue
        if low.startswith("buoys "):
            continue

        is_polygon = "polygon" in low or "polygon" in url_filename.lower()
        is_key_point_line = any(
            k in low for k in ("hazard", "discrepant federal", "safety zone", "autonomous", "construction", "naval", "space")
        )
        if not (is_polygon or is_key_point_line):
            continue

        if full_url not in seen:
            seen.add(full_url)
            links.append((label, url_filename, full_url, is_polygon))

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    poly_features, pt_features = [], []
    poly_sources, pt_sources = [], []

    for label, url_filename, url, is_polygon in sorted(links, key=lambda x: x[0]):
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            if r.status_code == 404:
                continue
            r.raise_for_status()
            data = r.json()
        except Exception as exc:
            print(f"Skipping {label}: {exc}")
            continue

        if data.get("type") != "FeatureCollection":
            continue

        layer_name = re.sub(r"\.geojson$", "", label, flags=re.IGNORECASE)
        if is_polygon:
            (RAW_DIR / sanitize_filename(url_filename)).write_text(
                json.dumps(data, indent=2, sort_keys=True), encoding="utf-8"
            )
            poly_sources.append(label)
            for feat in data.get("features", []):
                feat.setdefault("properties", {})["uscg_layer"] = layer_name
                poly_features.append(feat)
        else:
            pt_sources.append(label)
            for feat in data.get("features", []):
                feat.setdefault("properties", {})["uscg_layer"] = layer_name
                pt_features.append(feat)

    now = datetime.now(timezone.utc).isoformat()
    if poly_sources:
        write_if_features_changed(
            POLYGONS_PATH, poly_features, {"updated_utc": now, "source_files": poly_sources}
        )
    if pt_sources:
        write_if_features_changed(
            POINTS_LINES_PATH, pt_features, {"updated_utc": now, "source_files": pt_sources}
        )


def sync_ndbc_buoys():
    try:
        r = requests.get(NDBC_URL, headers=HEADERS, timeout=30)
        r.raise_for_status()
    except Exception as exc:
        print(f"NDBC fetch failed: {exc}")
        return

    features = []
    lines = r.text.splitlines()
    for line in lines[2:]:  # Skip header + units rows
        parts = line.split()
        if len(parts) < 15:
            continue
        stn = parts[0]
        try:
            lat, lon = float(parts[1]), float(parts[2])
        except ValueError:
            continue

        def clean(val, unit=""):
            return None if val in ("MM", "999", "99.0", "999.0") else f"{val}{unit}"

        wspd_ms = None if parts[9] == "MM" else float(parts[9])
        gst_ms = None if parts[10] == "MM" else float(parts[10])
        wvht_m = None if parts[11] == "MM" else float(parts[11])

        props = {
            "station": stn,
            "time_utc": f"{parts[3]}-{parts[4]}-{parts[5]} {parts[6]}:{parts[7]}Z",
            "wind_dir": clean(parts[8], "°"),
            "wind_kt": f"{wspd_ms * 1.94384:.1f} kt" if wspd_ms is not None else None,
            "gust_kt": f"{gst_ms * 1.94384:.1f} kt" if gst_ms is not None else None,
            "wave_m": f"{wvht_m:.1f} m" if wvht_m is not None else None,
            "wave_period_s": clean(parts[12], " s"),
            "air_temp_c": clean(parts[16], " °C") if len(parts) > 16 else None,
            "water_temp_c": clean(parts[17], " °C") if len(parts) > 17 else None,
        }
        # Only keep stations with at least wind or wave data
        if not (props["wind_kt"] or props["wave_m"]):
            continue

        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": {k: v for k, v in props.items() if v is not None},
        })

    if features:
        write_if_features_changed(
            BUOYS_PATH,
            features,
            {"updated_utc": datetime.now(timezone.utc).isoformat()},
        )


def sync_bnm_rss():
    alerts = []
    for sector, url in BNM_RSS_FEEDS.items():
        try:
            r = requests.get(url, headers=HEADERS, timeout=20)
            if not r.ok:
                continue
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:15]:
                alerts.append({
                    "sector": sector,
                    "title": (item.findtext("title") or "").strip(),
                    "link": (item.findtext("link") or "").strip(),
                    "pubDate": (item.findtext("pubDate") or "").strip(),
                    "description": BeautifulSoup(
                        item.findtext("description") or "", "html.parser"
                    ).get_text(" ", strip=True)[:500],
                })
        except Exception as exc:
            print(f"Skipping BNM RSS {sector}: {exc}")

    if alerts:
        payload = {
            "updated_utc": datetime.now(timezone.utc).isoformat(),
            "alerts": alerts,
        }
        BNM_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"Wrote {BNM_PATH.name} ({len(alerts)} BNM items).")


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    sync_uscg_msi()
    sync_ndbc_buoys()
    sync_bnm_rss()
