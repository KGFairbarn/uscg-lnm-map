import json
import math
import re
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin

import requests
from requests.adapters import HTTPAdapter
from bs4 import BeautifulSoup

MSI_URL = "https://navcen.uscg.gov/msi"
NDBC_URL = "https://www.ndbc.noaa.gov/data/latest_obs/latest_obs.txt"
BNM_INDEX_URL = "https://navcen.uscg.gov/subscribe-email-rss-feeds"

# Complete official USCG NAVCEN RSS feed catalog (used as fallback if NAVCEN index page is unreachable)
FALLBACK_BNM_FEEDS = {
    "Northeast Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_376/feed.rss",
    "Sector Boston": "https://public.govdelivery.com/topics/USDHSCG_377/feed.rss",
    "Sector Long Island Sound": "https://public.govdelivery.com/topics/USDHSCG_378/feed.rss",
    "Sector New York": "https://public.govdelivery.com/topics/USDHSCG_379/feed.rss",
    "Sector Northern New England": "https://public.govdelivery.com/topics/USDHSCG_380/feed.rss",
    "Sector Southeastern New England": "https://public.govdelivery.com/topics/USDHSCG_381/feed.rss",
    "East Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_250/feed.rss",
    "Sector Maryland-National Capital Region": "https://public.govdelivery.com/topics/USDHSCG_246/feed.rss",
    "Sector North Carolina": "https://public.govdelivery.com/topics/USDHSCG_249/feed.rss",
    "Sector Virginia": "https://public.govdelivery.com/topics/USDHSCG_247/feed.rss",
    "Sector Delaware Bay": "https://public.govdelivery.com/topics/USDHSCG_248/feed.rss",
    "Southeast Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_422/feed.rss",
    "Sector Charleston": "https://public.govdelivery.com/topics/USDHSCG_423/feed.rss",
    "Sector Jacksonville": "https://public.govdelivery.com/topics/USDHSCG_424/feed.rss",
    "Sector Miami": "https://public.govdelivery.com/topics/USDHSCG_425/feed.rss",
    "Sector San Juan": "https://public.govdelivery.com/topics/USDHSCG_426/feed.rss",
    "Sector Key West": "https://public.govdelivery.com/topics/USDHSCG_427/feed.rss",
    "Sector St. Petersburg": "https://public.govdelivery.com/topics/USDHSCG_428/feed.rss",
    "Heartland Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_414/feed.rss",
    "Sector Upper Mississippi River": "https://public.govdelivery.com/topics/USDHSCG_415/feed.rss",
    "Sector Lower Mississippi": "https://public.govdelivery.com/topics/USDHSCG_416/feed.rss",
    "Sector Ohio Valley": "https://public.govdelivery.com/topics/USDHSCG_417/feed.rss",
    "Sector Mobile": "https://public.govdelivery.com/topics/USDHSCG_418/feed.rss",
    "Sector New Orleans": "https://public.govdelivery.com/topics/USDHSCG_419/feed.rss",
    "Sector Houston/Galveston": "https://public.govdelivery.com/topics/USDHSCG_420/feed.rss",
    "Sector Corpus Christi": "https://public.govdelivery.com/topics/USDHSCG_421/feed.rss",
    "Great Lakes Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_430/feed.rss",
    "Sector Eastern Great Lakes": "https://public.govdelivery.com/topics/USDHSCG_431/feed.rss",
    "Sector Detroit": "https://public.govdelivery.com/topics/USDHSCG_432/feed.rss",
    "Sector Northern Great Lakes": "https://public.govdelivery.com/topics/USDHSCG_433/feed.rss",
    "Sector Lake Michigan": "https://public.govdelivery.com/topics/USDHSCG_523/feed.rss",
    "Southwest Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_435/feed.rss",
    "Sector San Diego": "https://public.govdelivery.com/topics/USDHSCG_436/feed.rss",
    "Sector LA/LB": "https://public.govdelivery.com/topics/USDHSCG_437/feed.rss",
    "Sector San Francisco": "https://public.govdelivery.com/topics/USDHSCG_438/feed.rss",
    "Sector Humboldt Bay": "https://public.govdelivery.com/topics/USDHSCG_439/feed.rss",
    "Northwest Coast Guard District (dpw)": "https://public.govdelivery.com/topics/USDHSCG_393/feed.rss",
    "Sector Columbia River": "https://public.govdelivery.com/topics/USDHSCG_394/feed.rss",
    "Sector Puget Sound": "https://public.govdelivery.com/topics/USDHSCG_396/feed.rss",
    "Sector Honolulu": "https://public.govdelivery.com/topics/USDHSCG_441/feed.rss",
    "Forces Micronesia/Sector Guam": "https://public.govdelivery.com/topics/USDHSCG_442/feed.rss",
    "Sector Southeast Alaska": "https://public.govdelivery.com/topics/USDHSCG_444/feed.rss",
    "Sector Western Alaska and U.S. Arctic": "https://public.govdelivery.com/topics/USDHSCG_445/feed.rss",
    "GPS Operational Advisories": "https://public.govdelivery.com/topics/USDHSCG_68/feed.rss",
    "GPS Notice Advisories to Navstar Users (NANUs)": "https://public.govdelivery.com/topics/USDHSCG_93/feed.rss",
    "Civil GPS Service Interface Committee": "https://public.govdelivery.com/topics/USDHSCG_57/feed.rss",
    "Atlantic Hazardous Weather Outlook": "https://public.govdelivery.com/topics/USDHSCG_279/feed.rss",
    "Pacific Hazardous Weather Outlook": "https://public.govdelivery.com/topics/USDHSCG_506/feed.rss",
}

NON_BNM_KEYWORDS = ("gps", "nanu", "weather outlook", "cgsic")


def feed_category(name: str) -> str:
    low = name.lower()
    if any(k in low for k in NON_BNM_KEYWORDS):
        return "GPS & Weather"
    return "USCG BNM"


def make_session(pool_size: int = 16) -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

DATA_DIR = Path("data")
RAW_DIR = DATA_DIR / "raw"
POLYGONS_PATH = DATA_DIR / "lnm_polygons.geojson"
POINTS_LINES_PATH = DATA_DIR / "lnm_points_lines.geojson"
BUOYS_PATH = DATA_DIR / "ndbc_buoys.geojson"
BNM_PATH = DATA_DIR / "bnm_alerts.json"
BNM_GEO_PATH = DATA_DIR / "bnm_geo.geojson"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USCG-USV-SA-Sync/2.5; +https://github.com)"
}

# Matches standard USCG BNM coordinate formats (DMS, DDM, and degree symbols)
COORD_RE = re.compile(
    r"(?P<lat_d>\d{1,2})\s*[-°\s]\s*(?P<lat_m>\d{1,2}(?:\.\d+)?)"
    r"(?:\s*[-'\s]\s*(?P<lat_s>\d{1,2}(?:\.\d+)?))?\s*[\"']?\s*(?P<lat_h>[NS])"
    r"[\s,/]+"
    r"(?P<lon_d>0?\d{1,3})\s*[-°\s]\s*(?P<lon_m>\d{1,2}(?:\.\d+)?)"
    r"(?:\s*[-'\s]\s*(?P<lon_s>\d{1,2}(?:\.\d+)?))?\s*[\"']?\s*(?P<lon_h>[EW])",
    re.IGNORECASE,
)

# Matches spelled-out coordinates (e.g. "42 DEGREES 10 MINUTES NORTH")
WORD_LAT_RE = re.compile(
    r"\b(?P<d>\d{1,2})\s*(?:degrees?|deg|°)"
    r"(?:\s*(?P<m>\d{1,2}(?:\.\d+)?)\s*(?:minutes?|min|')?)?"
    r"(?:\s*(?P<s>\d{1,2}(?:\.\d+)?)\s*(?:seconds?|sec|\")?)?\s*(?P<h>north|south|n|s)\b",
    re.IGNORECASE,
)

WORD_LON_RE = re.compile(
    r"\b(?P<d>0?\d{1,3})\s*(?:degrees?|deg|°)"
    r"(?:\s*(?P<m>\d{1,2}(?:\.\d+)?)\s*(?:minutes?|min|')?)?"
    r"(?:\s*(?P<s>\d{1,2}(?:\.\d+)?)\s*(?:seconds?|sec|\")?)?\s*(?P<h>east|west|e|w)\b",
    re.IGNORECASE,
)

# Matches phrases like "500-yard radius", "2 NM radius", "within 1,000 yards", "radius of 500 yards"
RADIUS_RE = re.compile(
    r"(?:within\s+(?:a\s+|an\s+)?"
    r"(?P<val1>\d[\d,]*(?:\.\d+)?)\s*[-]?\s*"
    r"(?P<unit1>nautical\s*miles?|nm|yards?|yds?|feet|foot|ft|meters?|m|kilometers?|km|miles?|mi)\b)"
    r"|"
    r"(?:(?P<val2>\d[\d,]*(?:\.\d+)?)\s*[-]?\s*"
    r"(?P<unit2>nautical\s*miles?|nm|yards?|yds?|feet|foot|ft|meters?|m|kilometers?|km|miles?|mi)\s+radius\b)"
    r"|"
    r"(?:radius\s+of\s+(?P<val3>\d[\d,]*(?:\.\d+)?)\s*[-]?\s*"
    r"(?P<unit3>nautical\s*miles?|nm|yards?|yds?|feet|foot|ft|meters?|m|kilometers?|km|miles?|mi)\b)",
    re.IGNORECASE,
)

TOPIC_ID_RE = re.compile(r"(USDHSCG_\d+)", re.IGNORECASE)

UNIT_TO_METERS = {
    "nm": 1852.0,
    "nautical mile": 1852.0,
    "nautical miles": 1852.0,
    "yd": 0.9144,
    "yds": 0.9144,
    "yard": 0.9144,
    "yards": 0.9144,
    "ft": 0.3048,
    "foot": 0.3048,
    "feet": 0.3048,
    "m": 1.0,
    "meter": 1.0,
    "meters": 1.0,
    "km": 1000.0,
    "kilometer": 1000.0,
    "kilometers": 1000.0,
    "mi": 1609.344,
    "mile": 1609.344,
    "miles": 1609.344,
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


def _to_dd(d: str, m: str | None, s: str | None, hemi: str) -> float:
    val = float(d) + (float(m) / 60.0 if m else 0.0) + (float(s) / 3600.0 if s else 0.0)
    return -val if hemi.upper()[0] in ("S", "W") else val


def extract_coords(text: str) -> list[list[float]]:
    # 1. Standard paired USCG coordinates (e.g. 43-04.5N 070-42.1W)
    coords = []
    for m in COORD_RE.finditer(text):
        lat = _to_dd(m.group("lat_d"), m.group("lat_m"), m.group("lat_s"), m.group("lat_h"))
        lon = _to_dd(m.group("lon_d"), m.group("lon_m"), m.group("lon_s"), m.group("lon_h"))
        if -90 <= lat <= 90 and -180 <= lon <= 180:
            pt = [round(lon, 6), round(lat, 6)]
            if not coords or coords[-1] != pt:
                coords.append(pt)
    if coords:
        return coords

    # 2. Spelled-out coordinates (e.g. "42 DEGREES 10 MINUTES NORTH, 41 DEGREES 40 MINUTES NORTH...")
    lats = [
        round(val, 6)
        for m in WORD_LAT_RE.finditer(text)
        if -90 <= (val := _to_dd(m.group("d"), m.group("m"), m.group("s"), m.group("h"))) <= 90
    ]
    lons = [
        round(val, 6)
        for m in WORD_LON_RE.finditer(text)
        if -180 <= (val := _to_dd(m.group("d"), m.group("m"), m.group("s"), m.group("h"))) <= 180
    ]

    # 2 latitudes + 2 longitudes = bounding box rectangle (e.g. Right Whale Slow Zones)
    if len(lats) == 2 and len(lons) == 2:
        min_lat, max_lat = min(lats), max(lats)
        min_lon, max_lon = min(lons), max(lons)
        return [
            [min_lon, min_lat],
            [max_lon, min_lat],
            [max_lon, max_lat],
            [min_lon, max_lat],
        ]

    # Matching count of spelled-out lats and lons = ordered points/polygon
    if lats and len(lats) == len(lons):
        return [[lon, lat] for lat, lon in zip(lats, lons)]

    return []


def extract_radius_meters(text: str) -> float | None:
    m = RADIUS_RE.search(text)
    if not m:
        return None
    raw_val = (m.group("val1") or m.group("val2") or m.group("val3")).replace(",", "")
    raw_unit = re.sub(
        r"\s+", " ", (m.group("unit1") or m.group("unit2") or m.group("unit3")).lower()
    ).strip()
    factor = UNIT_TO_METERS.get(raw_unit)
    if not factor:
        return None
    meters = float(raw_val) * factor
    return meters if 10.0 <= meters <= 92600.0 else None


def circle_polygon(lon: float, lat: float, radius_m: float, steps: int = 36) -> dict:
    earth_r = 6371008.8
    lat_r = math.radians(lat)
    lon_r = math.radians(lon)
    ang_dist = radius_m / earth_r

    ring = []
    for i in range(steps):
        brng = 2.0 * math.pi * i / steps
        p_lat = math.asin(
            math.sin(lat_r) * math.cos(ang_dist)
            + math.cos(lat_r) * math.sin(ang_dist) * math.cos(brng)
        )
        p_lon = lon_r + math.atan2(
            math.sin(brng) * math.sin(ang_dist) * math.cos(lat_r),
            math.cos(ang_dist) - math.sin(lat_r) * math.sin(p_lat),
        )
        ring.append([round(math.degrees(p_lon), 6), round(math.degrees(p_lat), 6)])
    ring.append(ring[0])
    return {"type": "Polygon", "coordinates": [ring]}


def discover_all_bnm_feeds() -> dict[str, str]:
    feeds = {}
    try:
        r = requests.get(BNM_INDEX_URL, headers=HEADERS, timeout=30)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")

        for row in soup.find_all("tr"):
            cells = row.find_all(["td", "th"])
            if not cells:
                continue
            name = cells[0].get_text(" ", strip=True)
            if not name or "subscribe to" in name.lower():
                continue

            rss_url = None
            for a in row.find_all("a", href=True):
                href = a["href"].strip()
                if "feed.rss" in href.lower():
                    rss_url = urljoin(BNM_INDEX_URL, href)
                    break
                m = TOPIC_ID_RE.search(href)
                if m:
                    rss_url = f"https://public.govdelivery.com/topics/{m.group(1).upper()}/feed.rss"

            if rss_url:
                feeds[name] = rss_url
    except Exception as exc:
        print(f"USCG RSS feed discovery failed: {exc}")

    if not feeds:
        feeds = dict(FALLBACK_BNM_FEEDS)
        print(f"Using fallback catalog ({len(feeds)} USCG RSS feeds).")
    else:
        print(f"Discovered {len(feeds)} USCG RSS feeds: {sorted(feeds.keys())}")
    return feeds


def sync_uscg_msi():
    session = make_session(pool_size=12)
    resp = session.get(MSI_URL, timeout=30)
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

        low = label.lower()
        if "light list" in low or url_filename.lower().startswith("lightlist"):
            continue
        if low.startswith("buoys "):
            continue

        is_polygon = "polygon" in low or "polygon" in url_filename.lower()
        is_key_point_line = any(
            k in low
            for k in ("hazard", "discrepant federal", "safety zone", "autonomous", "construction", "naval", "space")
        )
        if not (is_polygon or is_key_point_line):
            continue

        if full_url not in seen:
            seen.add(full_url)
            links.append((label, url_filename, full_url, is_polygon))

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    poly_features, pt_features = [], []
    poly_sources, pt_sources = [], []

    def fetch_geojson(item):
        label, url_filename, url, is_polygon = item
        try:
            r = session.get(url, timeout=30)
            if r.status_code == 404:
                return label, url_filename, is_polygon, None
            r.raise_for_status()
            return label, url_filename, is_polygon, r.json()
        except Exception as exc:
            print(f"Skipping {label}: {exc}")
            return label, url_filename, is_polygon, None

    fetched = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures = [ex.submit(fetch_geojson, item) for item in links]
        for fut in as_completed(futures):
            fetched.append(fut.result())

    for label, url_filename, is_polygon, data in sorted(fetched, key=lambda x: x[0]):
        if not data or data.get("type") != "FeatureCollection":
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
    for line in r.text.splitlines()[2:]:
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
        if not (props["wind_kt"] or props["wave_m"]):
            continue

        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": {k: v for k, v in props.items() if v is not None},
        })

    if features:
        write_if_features_changed(
            BUOYS_PATH, features, {"updated_utc": datetime.now(timezone.utc).isoformat()}
        )


def sync_bnm_rss():
    feeds = discover_all_bnm_feeds()
    alerts = []
    geo_features = []

    session = make_session(pool_size=16)

    def fetch_feed(sector_url):
        sector, url = sector_url
        try:
            r = session.get(url, timeout=30)
            if not r.ok:
                print(f"Skipping RSS {sector}: HTTP {r.status_code}")
                return sector, None
            return sector, ET.fromstring(r.content)
        except Exception as exc:
            print(f"Skipping RSS {sector}: {exc}")
            return sector, None

    fetched_roots = {}
    with ThreadPoolExecutor(max_workers=12) as ex:
        futures = [ex.submit(fetch_feed, item) for item in feeds.items()]
        for fut in as_completed(futures):
            sector, root = fut.result()
            if root is not None:
                fetched_roots[sector] = root

    for sector in sorted(feeds.keys()):
        root = fetched_roots.get(sector)
        if root is None:
            continue
        category = feed_category(sector)
        items = root.findall(".//item")
        for item in items[:25]:
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub_date = (item.findtext("pubDate") or "").strip()
            desc = BeautifulSoup(item.findtext("description") or "", "html.parser").get_text(" ", strip=True)

            coords = extract_coords(f"{title} {desc}")
            alerts.append({
                "sector": sector,
                "category": category,
                "title": title,
                "link": link,
                "pubDate": pub_date,
                "description": desc[:600],
                "has_geometry": len(coords) > 0,
            })

            if not coords:
                continue

            radius_m = None
            if len(coords) == 1:
                radius_m = extract_radius_meters(f"{title} {desc}")
                if radius_m:
                    geom = circle_polygon(coords[0][0], coords[0][1], radius_m)
                else:
                    geom = {"type": "Point", "coordinates": coords[0]}
            elif len(coords) == 2:
                geom = {"type": "LineString", "coordinates": coords}
            else:
                ring = coords + ([coords[0]] if coords[0] != coords[-1] else [])
                geom = {"type": "Polygon", "coordinates": [ring]}

            props = {
                "sector": sector,
                "category": category,
                "title": title,
                "pubDate": pub_date,
                "description": desc[:600],
                "link": link,
            }
            if radius_m:
                props["radius_m"] = round(radius_m, 1)

            geo_features.append({
                "type": "Feature",
                "geometry": geom,
                "properties": props,
            })

    now = datetime.now(timezone.utc).isoformat()
    sorted_sectors = sorted(feeds.keys())
    feed_categories = {s: feed_category(s) for s in sorted_sectors}
    if alerts:
        changed = True
        if BNM_PATH.exists():
            try:
                old = json.loads(BNM_PATH.read_text(encoding="utf-8"))
                if (
                    old.get("sectors") == sorted_sectors
                    and old.get("feed_categories") == feed_categories
                    and old.get("alerts") == alerts
                ):
                    changed = False
            except Exception:
                pass
        if changed:
            BNM_PATH.write_text(
                json.dumps(
                    {
                        "updated_utc": now,
                        "sectors": sorted_sectors,
                        "feed_categories": feed_categories,
                        "alerts": alerts,
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            print(f"Wrote {BNM_PATH.name} ({len(alerts)} items across {len(feeds)} feeds).")
        else:
            print(f"No changes for {BNM_PATH.name}; skipping.")
    if geo_features:
        write_if_features_changed(BNM_GEO_PATH, geo_features, {"updated_utc": now})


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    sync_uscg_msi()
    sync_ndbc_buoys()
    sync_bnm_rss()
