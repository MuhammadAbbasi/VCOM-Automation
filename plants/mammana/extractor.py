"""
plants/mammana/extractor.py — Dedicated VCOM Playwright extractor for
Castellare Mammana (PCLM - Castellamare del Golfo, systemId 2171130).

Extracts ONLY the 3 available requested metrics:
  1. Potenza AC      (20 x Huawei SUN2000-330KTL-H1, converted W -> kW)
  2. Potenza attiva  (Plant total power kW, POA W/m², Grid limit %)
  3. Irraggiamento   (6 irradiance sensors W/m²)

Uses an isolated Playwright profile (playwright_profile_mammana/) so it never
interferes with Mazara's VCOM login session.

Usage:
    python -u plants/mammana/extractor.py --once --date 2026-12-24
    python -u plants/mammana/extractor.py              # continuous 15-min loop
"""

import argparse
import logging
import re
import sys
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None

ROOT = Path(__file__).resolve().parent.parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if sys.platform == "win32" and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

from playwright.sync_api import sync_playwright

from plants.mammana.analyzer import analyze_date
from plants.mammana.db import get_vcom_credentials, init_db, load_config, save_extraction_status, save_metric_rows

LOG_PATH = ROOT / "logs" / "mammana_extractor.log"
PROFILE_DIR = ROOT / "playwright_profile_mammana"
BUSY_FLAG = ROOT / ".mammana_extraction_busy"

LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [MAMMANA] %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
    ],
)
logger = logging.getLogger("mammana_extractor")

METRICS = ["Potenza AC", "Potenza attiva", "Irraggiamento"]


def dismiss_popup(page) -> None:
    try:
        page.evaluate("""() => {
            document.querySelectorAll('.modal-backdrop').forEach(e => e.remove());
            document.querySelectorAll('.modal.show, .modal.fade.show').forEach(e => {
                e.classList.remove('show');
                e.style.display = 'none';
                e.setAttribute('aria-hidden', 'true');
            });
            document.querySelectorAll('[class*="missing-minute-values-modal"]').forEach(e => {
                e.style.display = 'none';
            });
            document.body.classList.remove('modal-open');
            document.body.style.overflow = '';
        }""")
    except Exception:
        pass


def dismiss_cookies(page) -> None:
    try:
        btn = page.locator('button:has-text("Usa solo i cookie necessari"), button:has-text("Accetta tutti i cookie")').first
        if btn.count() > 0:
            btn.click(timeout=2500)
    except Exception:
        pass


def ensure_logged_in(page, cfg: dict) -> None:
    url = cfg["system_url"]
    if "2171130" in page.url and "evaluation" in page.url and page.locator('input#username:visible, input[type="password"]:visible').count() == 0:
        return

    logger.info(f"Navigating to {url} ...")
    page.goto(url, timeout=60_000, wait_until="domcontentloaded")
    time.sleep(3)
    dismiss_cookies(page)

    username, password = get_vcom_credentials()
    has_login = page.locator("input#username:visible").count() > 0 or page.locator('input[type="password"]:visible').count() > 0
    if has_login and (not username or not password):
        raise RuntimeError(
            "Credenziali VCOM Mammana mancanti: impostare 'vcom.username'/'vcom.password' in "
            "plants/mammana/settings.json oppure MAMMANA_VCOM_USER/MAMMANA_VCOM_PASS."
        )

    if page.locator("input#username:visible").count() > 0:
        logger.info("Submitting Keycloak login...")
        page.locator("input#username").fill(username)
        if page.locator("input#password:visible").count() > 0:
            page.locator("input#password").fill(password)
            page.locator('button[type="submit"], input#kc-login, button:has-text("Accedi")').first.click()
        else:
            page.press("input#username", "Enter")
            page.wait_for_selector("input#password:visible", timeout=15_000)
            page.locator("input#password").fill(password)
            page.press("input#password", "Enter")
        time.sleep(5)
    elif page.locator('input[type="password"]:visible').count() > 0:
        logger.info("Submitting legacy login...")
        page.locator('input[type="text"]:visible').first.fill(username)
        page.locator('input[type="password"]:visible').first.fill(password)
        page.locator('button[type="submit"], button:has-text("Accedi"), button:has-text("Login")').first.click()
        time.sleep(5)

    dismiss_cookies(page)
    if "2171130" not in page.url or "evaluation" not in page.url:
        page.goto(url, timeout=60_000, wait_until="domcontentloaded")
        time.sleep(3)

    dismiss_popup(page)
    page.locator(r'text=/^\s*Potenza AC\s*$/i').first.wait_for(state="visible", timeout=25_000)
    logger.info("VCOM Evaluation dashboard ready.")


def _last_sunday(year: int, month: int) -> int:
    if month == 12:
        last_day = datetime(year + 1, 1, 1) - timedelta(days=1)
    else:
        last_day = datetime(year, month + 1, 1) - timedelta(days=1)
    # weekday(): Mon=0..Sun=6
    offset = (last_day.weekday() + 1) % 7
    return last_day.day - offset


def _tz_offset_for_date(target_date: str) -> str:
    """Return Europe/Rome UTC offset ('+01:00' CET or '+02:00' CEST) for YYYY-MM-DD."""
    try:
        y, m, d = (int(p) for p in target_date.split("-")[:3])
    except Exception:
        return datetime.now().astimezone().strftime("%z")[:3] + ":" + datetime.now().astimezone().strftime("%z")[3:]

    if ZoneInfo is not None:
        try:
            tz = ZoneInfo("Europe/Rome")
            raw = datetime(y, m, d, 12, 0, tzinfo=tz).strftime("%z")
            if len(raw) == 5:
                return f"{raw[:3]}:{raw[3:]}"
        except Exception:
            pass

    # Fallback when system tzdata is missing: deterministic EU DST rule (Europe/Rome)
    try:
        dst_start = datetime(y, 3, _last_sunday(y, 3), 1, 0, tzinfo=timezone.utc)
        dst_end = datetime(y, 10, _last_sunday(y, 10), 1, 0, tzinfo=timezone.utc)
        probe_utc = datetime(y, m, d, 11, 0, tzinfo=timezone.utc)
        return "+02:00" if (dst_start <= probe_utc < dst_end) else "+01:00"
    except Exception:
        raw = datetime(y, m, d, 12, 0).astimezone().strftime("%z")
        return f"{raw[:3]}:{raw[3:]}" if len(raw) == 5 else "+01:00"


def _with_date_range(raw_url: str, target_date: str) -> str:
    parsed = urllib.parse.urlsplit(raw_url)
    qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    tz_off = _tz_offset_for_date(target_date)
    qs["date"] = [f"{target_date}T00:00:00{tz_off}"]
    qs["endDate"] = [f"{target_date}T23:59:59{tz_off}"]
    new_query = urllib.parse.urlencode(qs, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment))


def _ensure_table_and_extract(page, metric_name: str, target_date: str) -> tuple[list[str], list[list[str]]]:
    logger.info(f"Extracting '{metric_name}' for {target_date}...")
    # Click sidebar tab
    tab_btn = page.locator(f'text=/^\\s*{re.escape(metric_name)}\\s*$/i').first
    tab_btn.wait_for(state="visible", timeout=15_000)
    tab_btn.click(force=True)
    time.sleep(2.5)
    dismiss_popup(page)

    # Check if URL reflects requested date; if not, navigate with explicit date/endDate query
    today_str = datetime.now().strftime("%Y-%m-%d")
    if target_date != today_str or f"date={target_date}" not in urllib.parse.unquote(page.url):
        dated_url = _with_date_range(page.url, target_date)
        page.goto(dated_url, timeout=45_000, wait_until="domcontentloaded")
        time.sleep(3)
        dismiss_popup(page)

    # Try toggling minute values OFF/5-min if needed; if already has active button leave as default 5-min/minute
    # Switch to Dati tab
    page.evaluate("window.scrollTo(0, 450)")
    time.sleep(0.5)
    dati_tab = page.locator(r'text=/^\s*(Dati|Data)\s*$/i').last
    dati_tab.wait_for(state="visible", timeout=12_000)
    dati_tab.click(force=True)

    page.locator("#infotab-data table tbody tr").first.wait_for(state="visible", timeout=20_000)
    result = page.evaluate("""() => {
        const table = document.querySelector('#infotab-data table');
        if (!table) return { headers: [], rows: [] };
        const headers = Array.from(table.querySelectorAll('thead tr th')).map(th => th.innerText.trim());
        const rows = Array.from(table.querySelectorAll('tbody tr')).map(tr =>
            Array.from(tr.querySelectorAll('td')).map(td => td.innerText.trim())
        );
        return { headers, rows };
    }""")
    headers = result.get("headers", [])
    rows = result.get("rows", [])
    logger.info(f"  '{metric_name}': {len(headers)} cols, {len(rows)} rows")
    return headers, rows


def run_cycle(target_date: str, headless: bool = True, send_alerts: bool = True) -> bool:
    init_db()
    cfg = load_config()
    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    BUSY_FLAG.write_text(datetime.now().isoformat(), encoding="utf-8")

    ok_count = 0
    try:
        with sync_playwright() as p:
            ctx = p.chromium.launch_persistent_context(
                user_data_dir=str(PROFILE_DIR),
                headless=headless,
                viewport={"width": 1450, "height": 950},
                args=["--disable-dev-shm-usage", "--no-sandbox"],
            )
            page = ctx.pages[0] if ctx.pages else ctx.new_page()
            page.set_default_timeout(15_000)
            try:
                ensure_logged_in(page, cfg)
                for metric in METRICS:
                    saved = 0
                    last_err = None
                    for attempt in (1, 2):
                        try:
                            headers, rows = _ensure_table_and_extract(page, metric, target_date)
                            if headers and rows:
                                saved = save_metric_rows(target_date, metric, headers, rows)
                                save_extraction_status(target_date, metric, "success" if saved > 0 else "empty", len(rows))
                                logger.info(f"  [OK] Saved {saved} points ({len(rows)} rows) for '{metric}'")
                                ok_count += 1
                                break
                            else:
                                save_extraction_status(target_date, metric, "empty", 0)
                                break
                        except Exception as exc:
                            last_err = exc
                            logger.warning(f"  Attempt {attempt} failed for '{metric}': {exc}")
                            time.sleep(2)
                    else:
                        save_extraction_status(target_date, metric, "error", 0)
                        logger.error(f"  [ERR] '{metric}' failed after retries: {last_err}")
            finally:
                ctx.close()

        # Analyze even if only partial metrics succeeded
        today_str = datetime.now().strftime("%Y-%m-%d")
        do_alerts = bool(send_alerts and target_date == today_str)
        analyze_date(target_date, send_alerts=do_alerts)
        return ok_count > 0
    finally:
        BUSY_FLAG.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Castellare Mammana VCOM Extractor (3 metrics)")
    parser.add_argument("--once", action="store_true", help="Run a single extraction cycle and exit")
    parser.add_argument("--date", type=str, default=None, help="Target date YYYY-MM-DD (default: today)")
    parser.add_argument("--interval", type=int, default=900, help="Loop interval in seconds (default: 900)")
    parser.add_argument("--visible", action="store_true", help="Show Chromium window")
    parser.add_argument("--no-alerts", action="store_true", help="Disable Telegram alerts for this run")
    args = parser.parse_args()

    headless = not args.visible
    if args.once:
        target = args.date or datetime.now().strftime("%Y-%m-%d")
        ok = run_cycle(target, headless=headless, send_alerts=not args.no_alerts)
        sys.exit(0 if ok else 1)

    logger.info(f"Starting continuous Mammana extraction loop (interval={args.interval}s)...")
    while True:
        target = datetime.now().strftime("%Y-%m-%d")
        try:
            run_cycle(target, headless=headless, send_alerts=not args.no_alerts)
        except Exception as exc:
            logger.error(f"Extraction cycle failed: {exc}")
        time.sleep(max(60, args.interval))


if __name__ == "__main__":
    main()
