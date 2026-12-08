import json
import re
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter

BASE_URL = "https://nauticalcharts.noaa.gov/publications/coast-pilot/files"
OUT_DIR = Path("data") / "coast_pilot"
INDEX_PATH = OUT_DIR / "index.json"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USCG-USV-SA-Sync/2.6; +https://github.com)"
}

# Official NOAA Coast Pilot volume accent colors (from NOAA xml2html.js)
BOOK_COLORS = {
    1: "#007ec2",
    2: "#eab308",
    3: "#00a984",
    4: "#e41d2e",
    5: "#35a4c7",
    6: "#b71e40",
    7: "#882574",
    8: "#008385",
    9: "#ebac67",
    10: "#de7869",
}


def make_session(pool_size: int = 16) -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def get_attr_ci(elem: ET.Element, *names: str) -> str:
    lower_map = {k.lower(): v for k, v in elem.attrib.items()}
    for name in names:
        val = lower_map.get(name.lower())
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def clean_text(elem: ET.Element | None) -> str:
    if elem is None:
        return ""
    raw = "".join(elem.itertext())
    return re.sub(r"\s+", " ", raw).strip()


def compute_bboxes(features: list[dict]) -> list[list[float]]:
    """Return one [s, w, n, e] bbox, or two if features span the antimeridian (e.g. Aleutians/Guam)."""
    if not features:
        return []
    west_hemi = [f for f in features if f["lon"] < 0]
    east_hemi = [f for f in features if f["lon"] >= 0]

    def bbox_of(pts):
        lats = [p["lat"] for p in pts]
        lons = [p["lon"] for p in pts]
        return [round(min(lats), 4), round(min(lons), 4), round(max(lats), 4), round(max(lons), 4)]

    if west_hemi and east_hemi:
        return [bbox_of(west_hemi), bbox_of(east_hemi)]
    return [bbox_of(features)]


def parse_chapter_xml(content: bytes, book_num: int, ch_key: str) -> list[dict]:
    root = ET.fromstring(content.lstrip(b"\xef\xbb\xbf"))
    records = []
    current_section = ""

    chapter_el = root.find("Chapter")
    if chapter_el is None:
        chapter_el = root

    for child in chapter_el:
        tag = child.tag
        if tag in ("paragraphHeader", "chartHeader"):
            hdr = clean_text(child)
            if hdr:
                current_section = hdr[:120]
            continue

        if tag != "paragraph":
            continue

        geos = child.findall(".//CP_GEO_LOC")
        if not geos:
            continue

        para_idx = clean_text(child.find("paraIndex"))
        para_text = clean_text(child.find("paraText")) or clean_text(child)
        if not para_text:
            continue

        seen_in_para = set()
        for g in geos:
            lat_s = get_attr_ci(g, "lat_dec")
            lon_s = get_attr_ci(g, "long_dec", "lon_dec")
            name = get_attr_ci(g, "feature_name") or clean_text(g)
            fclass = get_attr_ci(g, "feature_class")
            state = get_attr_ci(g, "state_alpha")

            if not lat_s or not lon_s or not name:
                continue
            try:
                lat = round(float(lat_s), 5)
                lon = round(float(lon_s), 5)
            except ValueError:
                continue
            if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
                continue
            if abs(lat) < 0.001 and abs(lon) < 0.001:
                continue

            dedup_key = (name.lower(), round(lat, 3), round(lon, 3))
            if dedup_key in seen_in_para:
                continue
            seen_in_para.add(dedup_key)

            records.append({
                "key": dedup_key,
                "name": name,
                "fclass": fclass,
                "state": state,
                "lat": lat,
                "lon": lon,
                "ch": ch_key,
                "para": para_idx,
                "section": current_section,
                "text": para_text[:1200],
            })
    return records


def sync_book(session: requests.Session, book_num: int) -> dict | None:
    manifest_url = f"{BASE_URL}/CP{book_num}.xml"
    try:
        r = session.get(manifest_url, timeout=30)
        r.raise_for_status()
        root = ET.fromstring(r.content.lstrip(b"\xef\xbb\xbf"))
    except Exception as exc:
        print(f"Skipping CP{book_num} manifest: {exc}")
        return None

    edition = (root.findtext("Edition") or "").strip()
    year = (root.findtext("Year") or "").strip()
    desc = re.sub(r"\s+", " ", (root.findtext("description") or "").strip())
    full_pdf = (root.findtext("FullPdfPath") or f"CPB{book_num}_WEB.pdf").strip()

    chapters_meta = {}
    chapter_jobs = []
    for idx, ch in enumerate(root.findall(".//Chapter")):
        ch_title = (ch.findtext("Title") or "").strip()
        ch_desc = (ch.findtext("Desc") or "").strip()
        pdf_path = (ch.findtext("pdfpath") or "").strip()
        xml_path = (ch.findtext("xmlpath") or "").strip()
        if not xml_path:
            continue

        # Skip non-geographic front matter / index / NMR appendix XMLs
        low_xml = xml_path.lower()
        if any(skip in low_xml for skip in ("front", "index", "nmr", "appendix")):
            continue

        m = re.search(r"_C(\d+)_", xml_path, re.IGNORECASE)
        ch_key = str(int(m.group(1))) if m else str(idx)
        pdf_url = f"{BASE_URL}/cp{book_num}/{pdf_path}" if pdf_path else ""
        xml_url = f"{BASE_URL}/cp{book_num}/{xml_path}"

        chapters_meta[ch_key] = {
            "title": ch_title or f"Chapter {ch_key}",
            "desc": ch_desc,
            "pdf": pdf_url,
        }
        chapter_jobs.append((ch_key, xml_url))

    def fetch_chapter(job):
        ch_key, xml_url = job
        try:
            resp = session.get(xml_url, timeout=30)
            if not resp.ok:
                return ch_key, []
            return ch_key, parse_chapter_xml(resp.content, book_num, ch_key)
        except Exception as exc:
            print(f"Skipping CP{book_num} ch {ch_key}: {exc}")
            return ch_key, []

    chapter_results = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        futures = [ex.submit(fetch_chapter, job) for job in chapter_jobs]
        for fut in as_completed(futures):
            ch_key, recs = fut.result()
            chapter_results[ch_key] = recs

    # Merge records per unique feature in deterministic chapter order
    merged = {}
    for ch_key, _ in chapter_jobs:
        for rec in chapter_results.get(ch_key, []):
            k = rec["key"]
            entry = {"p": rec["para"], "ch": rec["ch"], "t": rec["text"]}
            if k not in merged:
                merged[k] = {
                    "n": rec["name"],
                    "c": rec["fclass"],
                    "s": rec["state"],
                    "lat": rec["lat"],
                    "lon": rec["lon"],
                    "ch": rec["ch"],
                    "entries": [entry],
                }
            else:
                feat = merged[k]
                # Avoid duplicate identical paragraphs and cap at 5 paragraphs per feature
                if len(feat["entries"]) < 5 and not any(
                    e["ch"] == entry["ch"] and e["p"] == entry["p"] for e in feat["entries"]
                ):
                    feat["entries"].append(entry)

    features = sorted(merged.values(), key=lambda f: (f["n"].lower(), f["lat"], f["lon"]))
    color = BOOK_COLORS.get(book_num, "#007ec2")

    payload = {
        "book": book_num,
        "title": f"Coast Pilot {book_num}",
        "edition": edition,
        "year": year,
        "description": desc,
        "color": color,
        "pdf_url": f"{BASE_URL}/cp{book_num}/{full_pdf}",
        "chapters": chapters_meta,
        "features": features,
    }

    book_path = OUT_DIR / f"cp{book_num}.json"
    serialized = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    if not book_path.exists() or book_path.read_text(encoding="utf-8") != serialized:
        book_path.write_text(serialized, encoding="utf-8")
        print(f"Wrote cp{book_num}.json ({len(features)} features, {len(serialized) // 1024} KB).")
    else:
        print(f"No changes for cp{book_num}.json ({len(features)} features).")

    return {
        "book": book_num,
        "title": f"Coast Pilot {book_num}",
        "edition": edition,
        "year": year,
        "description": desc,
        "color": color,
        "pdf_url": f"{BASE_URL}/cp{book_num}/{full_pdf}",
        "file": f"cp{book_num}.json",
        "bboxes": compute_bboxes(features),
        "feature_count": len(features),
        "chapter_count": len(chapters_meta),
    }


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    session = make_session(pool_size=20)
    books = []

    for book_num in range(1, 11):
        meta = sync_book(session, book_num)
        if meta:
            books.append(meta)

    if not books:
        raise RuntimeError("Failed to sync any Coast Pilot volumes.")

    now = datetime.now(timezone.utc).isoformat()
    changed = True
    if INDEX_PATH.exists():
        try:
            old = json.loads(INDEX_PATH.read_text(encoding="utf-8"))
            if old.get("books") == books:
                changed = False
        except Exception:
            pass

    if changed:
        index_payload = {
            "updated_utc": now,
            "source": "https://nauticalcharts.noaa.gov/publications/coast-pilot/index.html",
            "books": books,
        }
        INDEX_PATH.write_text(json.dumps(index_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        total_feats = sum(b["feature_count"] for b in books)
        print(f"Wrote {INDEX_PATH} ({len(books)} volumes, {total_feats} total geotagged features).")
    else:
        print(f"No changes for {INDEX_PATH}; skipping.")


if __name__ == "__main__":
    main()
