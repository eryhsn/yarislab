#!/usr/bin/env python3
"""
YarisLab Faz 2B — Canlı AGF & Ganyan Kesit Toplayıcı (Sıfır Harici Bağımlılık)
Her çalıştırıldığında o günkü Türkiye hipodromlarının canlı AGF, Ganyan, eküri ve
koşmaz kesitlerini zaman damgası ve SHA-256 hash ile data/agf_snapshots/YYYY-MM-DD.csv
dosyasına ekler.

Düzeltmeler (v2):
- TJK AGF bloğundaki hayalet/başka-koşu at satırları ASCII-katlamalı isim doğrulaması + tekilleştirme ile elenir.
- Açılmamış ganyan havuzu sentinel değeri (>= 999.0 veya <= 0) boş bırakılır.
- Birleşik eküri AGF yüzdesi (ekuri_agf_yuzde) eklenir; mevcut gün dosyası varsa eski başlık korunur.
"""

from __future__ import annotations

import csv
import hashlib
import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

TSI = timezone(timedelta(hours=3))
USER_AGENT = "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
BASE_URL = "https://ebayi.tjk.org/s/d/program"
OUT_DIR = os.path.join("data", "agf_snapshots")

CSV_FIELDS = [
    "cekilme_zamani_tsi",
    "kaynak_agf_saati",
    "tarih",
    "hipodrom",
    "kosu_id",
    "kosu_no",
    "kosu_saati",
    "havuz_adi",
    "ayak_no",
    "havuz_baslangic_saati",
    "karar_anina_kalan_sn",
    "kosuya_kalan_sn",
    "resmi_agf",
    "at_id",
    "at_no",
    "at_adi",
    "ekuri",
    "kosmaz",
    "agf_yuzde",
    "agf_sirasi",
    "canli_ganyan",
    "ham_veri_hash",
    "ekuri_agf_yuzde",
]

ASCII_FOLD_MAP = str.maketrans({
    "İ": "I", "I": "I", "ı": "I", "i": "I",
    "Ğ": "G", "ğ": "G",
    "Ü": "U", "ü": "U",
    "Ş": "S", "ş": "S",
    "Ö": "O", "ö": "O",
    "Ç": "C", "ç": "C",
})


def normalize_name(val: object) -> str:
    if not val:
        return ""
    s = str(val).strip().translate(ASCII_FOLD_MAP).upper()
    return " ".join(s.split())


def fetch_json(url: str, timeout: int = 20, retries: int = 3) -> tuple[object, str] | tuple[None, None]:
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw_bytes = resp.read()
            raw_hash = hashlib.sha256(raw_bytes).hexdigest()[:16]
            return json.loads(raw_bytes.decode("utf-8")), raw_hash
        except (urllib.error.URLError, http.client.IncompleteRead, OSError, TimeoutError, json.JSONDecodeError) as exc:
            print(f"[WARN] ({attempt}/{retries}) {url} okunamadi: {exc}", file=sys.stderr)
            if attempt < retries:
                time.sleep(2 * attempt)
    return None, None


def parse_float_tr(val: object) -> str:
    if val is None or val == "":
        return ""
    s = str(val).strip().replace(",", ".")
    try:
        return f"{float(s):.2f}"
    except ValueError:
        return ""


def parse_ganyan(val: object) -> str:
    if val is None or val == "":
        return ""
    s = str(val).strip().replace(",", ".")
    try:
        num = float(s)
        # TJK havuz acilmadan once 999.99 (veya 0) sentinel degeri dondurur
        if num <= 0.0 or num >= 999.0:
            return ""
        return f"{num:.2f}"
    except ValueError:
        return ""


def seconds_until(now_tsi: datetime, date_str: str, hhmm: str) -> str:
    if not hhmm or ":" not in hhmm:
        return ""
    try:
        dt = datetime.strptime(f"{date_str} {hhmm.strip()}", "%Y-%m-%d %H:%M").replace(tzinfo=TSI)
        return str(int((dt - now_tsi).total_seconds()))
    except ValueError:
        return ""


def parse_hipodrom_rows(
    data: dict,
    raw_hash: str,
    hip_key: str,
    date_iso: str,
    now_tsi: datetime,
    cekilme_ts: str,
) -> tuple[list[dict[str, object]], int]:
    kosu_meta: dict[str, dict] = {}
    at_meta: dict[tuple[str, str], dict] = {}
    for k in data.get("kosular") or []:
        kno = str(k.get("NO", ""))
        kosu_meta[kno] = k
        for a in k.get("atlar") or []:
            at_meta[(kno, str(a.get("NO", "")))] = a

    rows: list[dict[str, object]] = []
    skipped_ghost = 0
    agf_pools = data.get("agf") or []
    for pool in agf_pools:
        havuz_adi = str(pool.get("BAHIS", ""))
        resmi = bool(pool.get("RESMI", False))
        agf_saat = str(pool.get("AGFMODTIME", ""))
        pool_kosular = pool.get("kosular") or []
        if not pool_kosular:
            continue

        first_kno = str(pool_kosular[0].get("NO", ""))
        havuz_saat = str(kosu_meta.get(first_kno, {}).get("SAAT", ""))
        karar_kalan = seconds_until(now_tsi, date_iso, havuz_saat)

        for ayak_idx, pk in enumerate(pool_kosular, start=1):
            kno = str(pk.get("NO", ""))
            km = kosu_meta.get(kno, {})
            kosu_saat = str(km.get("SAAT", ""))
            kosu_kalan = seconds_until(now_tsi, date_iso, kosu_saat)
            seen_horses: set[str] = set()

            for pa in pk.get("atlar") or []:
                ano = str(pa.get("NO", ""))
                am = at_meta.get((kno, ano), {})

                pa_name = normalize_name(pa.get("AD"))
                am_name = normalize_name(am.get("AD"))

                # TJK AGF blogundaki hayalet/baska-kosu satirlarini isim kontroluyle ele
                if not am or (pa_name and am_name and pa_name != am_name):
                    skipped_ghost += 1
                    continue

                if ano in seen_horses:
                    skipped_ghost += 1
                    continue
                seen_horses.add(ano)

                rows.append({
                    "cekilme_zamani_tsi": cekilme_ts,
                    "kaynak_agf_saati": agf_saat,
                    "tarih": date_iso,
                    "hipodrom": hip_key,
                    "kosu_id": km.get("KOD", ""),
                    "kosu_no": kno,
                    "kosu_saati": kosu_saat,
                    "havuz_adi": havuz_adi,
                    "ayak_no": ayak_idx,
                    "havuz_baslangic_saati": havuz_saat,
                    "karar_anina_kalan_sn": karar_kalan,
                    "kosuya_kalan_sn": kosu_kalan,
                    "resmi_agf": resmi,
                    "at_id": am.get("KOD", ""),
                    "at_no": ano,
                    "at_adi": am.get("AD") or pa.get("AD", ""),
                    "ekuri": am.get("EKURI", False),
                    "kosmaz": am.get("KOSMAZ", False),
                    "agf_yuzde": parse_float_tr(pa.get("AGFORAN")),
                    "agf_sirasi": pa.get("AGFSIRANO", ""),
                    "canli_ganyan": parse_ganyan(am.get("GANYAN")),
                    "ham_veri_hash": raw_hash,
                    "ekuri_agf_yuzde": parse_float_tr(pa.get("EKURIAGFORAN")),
                })

    return rows, skipped_ghost


def collect_day(target_date: str | None = None) -> int:
    now_tsi = datetime.now(TSI)
    date_iso = target_date or now_tsi.strftime("%Y-%m-%d")
    date_compact = date_iso.replace("-", "")
    cekilme_ts = now_tsi.strftime("%Y-%m-%d %H:%M:%S")

    meetings_url = f"{BASE_URL}/{date_compact}/yarislar.json"
    meetings, _ = fetch_json(meetings_url)
    if not isinstance(meetings, list):
        print(f"[INFO] {date_iso} icin yaris listesi bulunamadi.")
        return 0

    tr_meetings = [
        m for m in meetings
        if isinstance(m, dict)
        and m.get("GUN") not in (None, "")
        and str(m.get("KEY", "")).upper() != "KARMA"
    ]

    if not tr_meetings:
        print(f"[INFO] {date_iso} icin Turkiye yarisi yok.")
        return 0

    rows: list[dict[str, object]] = []
    total_skipped = 0
    for m in tr_meetings:
        hip_key = str(m["KEY"])
        full_url = f"{BASE_URL}/{date_compact}/full/{hip_key}.json"
        data, raw_hash = fetch_json(full_url)
        if not isinstance(data, dict):
            continue
        hip_rows, skipped = parse_hipodrom_rows(data, raw_hash or "", hip_key, date_iso, now_tsi, cekilme_ts)
        rows.extend(hip_rows)
        total_skipped += skipped

    if not rows:
        print(f"[INFO] {date_iso} icin henuz AGF verisi acilmamis.")
        return 0

    os.makedirs(OUT_DIR, exist_ok=True)
    out_path = os.path.join(OUT_DIR, f"{date_iso}.csv")
    write_header = not os.path.exists(out_path)

    # Ayni gunun mevcut CSV'si eski sutun semasindaysa sutun kaymasi olmasin diye mevcut basligi koru
    active_fields = CSV_FIELDS
    if not write_header:
        with open(out_path, "r", encoding="utf-8", newline="") as existing_fh:
            first_line = existing_fh.readline().strip()
            if first_line:
                active_fields = first_line.split(";")

    with open(out_path, "a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=active_fields, delimiter=";", extrasaction="ignore")
        if write_header:
            writer.writeheader()
        writer.writerows(rows)

    print(
        f"[OK] {date_iso} | {len(tr_meetings)} hipodrom | +{len(rows)} satir "
        f"(elenen hayalet: {total_skipped}) -> {out_path}"
    )
    return len(rows)


if __name__ == "__main__":
    arg_date = sys.argv[1] if len(sys.argv) > 1 else None
    collect_day(arg_date)
