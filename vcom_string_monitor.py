"""
vcom_string_monitor.py — Parallel Playwright scraper for detailed DC String telemetry.

Extracts "Corrente DC stringhe" (UDCTJ8N1) containing all 864 physical string inputs
across 36 inverters, maps them using configurazione_mppt_string.xlsx, and updates SQLite.
Runs in parallel with vcom_monitor.py using an isolated profile directory.
"""

import logging
import os
import shutil
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path
from logging.handlers import RotatingFileHandler
import pandas as pd
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent
LOG_PATH = ROOT / "monitoring_strings.log"
PROFILE_DIR = ROOT / "playwright_profile_strings"
MASTER_PROFILE_DIR = ROOT / "playwright_profile"
DATA_DIR = ROOT / "extracted_data"
CONFIG_PATH = ROOT / "config.json"
ERRORS_DIR = ROOT / "errors"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [STRINGS] %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        RotatingFileHandler(LOG_PATH, maxBytes=100_000_000, backupCount=2, encoding="utf-8"),
    ],
)
logger = logging.getLogger("vcom_string_monitor")

# Add SQLite log handler if available
try:
    from db.db_manager import SQLiteLogHandler
    _sqlite_handler = SQLiteLogHandler(source_name="strings")
    _sqlite_handler.setFormatter(logging.Formatter("%(asctime)s [STRINGS] %(levelname)s %(message)s"))
    logger.addHandler(_sqlite_handler)
except Exception:
    pass

from extraction_code.base_monitor import load_config, dismiss_popup, login


def _is_on_login_page(page) -> bool:
    """Return True if the browser is showing a login form."""
    try:
        return (
            page.locator('input#username:visible, input[type="password"]:visible').count() > 0
            or "login" in page.url.lower()
            or "auth" in page.url.lower()
        )
    except Exception:
        return False


def ensure_profile_ready() -> None:
    """Ensure playwright_profile_strings exists, copying auth session from master profile if needed."""
    if not PROFILE_DIR.exists():
        if MASTER_PROFILE_DIR.exists():
            logger.info("Initializing playwright_profile_strings from master playwright_profile...")
            try:
                shutil.copytree(MASTER_PROFILE_DIR, PROFILE_DIR, ignore_dangling_symlinks=True)
                logger.info("Profile copied successfully.")
            except Exception as e:
                logger.warning(f"Could not copy master profile: {e}")
        else:
            PROFILE_DIR.mkdir(parents=True, exist_ok=True)


def download_and_save_strings(page) -> bool:
    """Navigate to evaluation, click 'Corrente DC stringhe', export CSV and save to DB."""
    cfg = load_config()
    system_url = cfg.get("SYSTEM_URL", "https://vcom.meteocontrol.com/vcom/evaluation/index/index/systemId/2144635")
    
    logger.info("Navigating to VCOM Evaluation dashboard...")
    page.goto(system_url, timeout=90_000)
    page.wait_for_load_state("networkidle", timeout=45_000)
    dismiss_popup(page)

    if _is_on_login_page(page):
        logger.warning("Session expired — logging in...")
        login(page)
        dismiss_popup(page)
        page.goto(system_url, timeout=90_000)
        page.wait_for_load_state("networkidle", timeout=45_000)

    # Locate Corrente DC stringhe in #chartSelection
    logger.info("Locating 'Corrente DC stringhe' in chart selection...")
    try:
        page.locator("#chartSelection").wait_for(state="attached", timeout=30_000)
    except Exception as e:
        logger.warning(f"Note on #chartSelection attach: {e}")

    item = page.locator('#chartSelection div:has-text("Corrente DC stringhe"), .custom-title:has-text("Corrente DC stringhe")').last
    if item.count() == 0:
        logger.warning("Retrying navigation to ensure chartSelection is loaded...")
        page.goto(system_url, timeout=90_000)
        page.wait_for_load_state("networkidle", timeout=30_000)
        dismiss_popup(page)
        item = page.locator('#chartSelection div:has-text("Corrente DC stringhe"), .custom-title:has-text("Corrente DC stringhe")').last

    if item.count() == 0:
        logger.error("Could not find 'Corrente DC stringhe' in chart selection!")
        return False

    logger.info("Selecting 'Corrente DC stringhe' chart...")
    try:
        item.click(force=True)
    except Exception:
        page.evaluate("""() => {
            const els = Array.from(document.querySelectorAll('#chartSelection div, .custom-title'));
            const target = els.find(e => e.innerText && e.innerText.includes('Corrente DC stringhe'));
            if (target) target.click();
        }""")
    dismiss_popup(page)

    try:
        page.wait_for_load_state("networkidle", timeout=45_000)
    except Exception:
        pass
    time.sleep(4)

    # Locate Highcharts export menu button
    logger.info("Locating Highcharts export button...")
    export_btn = page.locator('g:has(> title):has-text("diagramma")').last
    if not export_btn.is_visible():
        logger.warning("Export button not visible by text — searching by title element...")
        try:
            export_btn = page.locator('g > title:has-text("diagramma")').locator("..").last
        except Exception:
            pass

    if not export_btn.is_visible():
        logger.error("Highcharts export button is not visible!")
        ERRORS_DIR.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=str(ERRORS_DIR / "strings_export_button_missing.png"))
        return False

    export_btn.click()
    time.sleep(1.5)

    csv_item = page.locator('text="Scarica come file CSV"').first
    if not csv_item.is_visible():
        logger.error("'Scarica come file CSV' menu item not visible!")
        return False

    logger.info("Triggering CSV download from Highcharts...")
    today_str = datetime.now().strftime("%Y-%m-%d")
    out_csv = DATA_DIR / f"corrente_dc_stringhe_{today_str}.csv"
    latest_csv = DATA_DIR / "corrente_dc_stringhe_latest.csv"
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    with page.expect_download(timeout=60_000) as dl_info:
        csv_item.click()
    
    download = dl_info.value
    download.save_as(str(out_csv))
    shutil.copy2(out_csv, latest_csv)
    file_size_kb = out_csv.stat().st_size / 1024
    logger.info(f"Downloaded CSV successfully: {out_csv.name} ({file_size_kb:.1f} KB)")

    # Ingest CSV into DB
    logger.info("Ingesting string CSV into database...")
    from db.db_manager import save_corrente_dc_stringhe
    df = pd.read_csv(out_csv, sep=";", encoding="utf-8-sig")
    save_corrente_dc_stringhe(df, today_str)
    logger.info("[OK] String telemetry successfully parsed and committed to database.")
    return True


def run_single_cycle() -> bool:
    """Run one extraction cycle in a fresh browser context."""
    ensure_profile_ready()
    is_headless = os.environ.get("VCOM_HEADLESS", "true").lower() == "true"
    success = False

    with sync_playwright() as p:
        context = None
        try:
            logger.info("Launching browser context for DC String extraction...")
            context = p.chromium.launch_persistent_context(
                user_data_dir=str(PROFILE_DIR),
                headless=is_headless,
                viewport={"width": 1600, "height": 1000},
                args=["--disable-dev-shm-usage"]
            )
            page = context.pages[0] if context.pages else context.new_page()
            success = download_and_save_strings(page)
        except Exception as e:
            logger.error(f"Error in string extraction cycle: {e}\n{traceback.format_exc()}")
        finally:
            if context:
                try:
                    context.close()
                    logger.info("Browser context closed. RAM released.")
                except Exception:
                    pass
    return success


def main():
    logger.info("==================================================")
    logger.info("   MAZARA SCADA - PARALLEL DC STRING EXTRACTOR   ")
    logger.info("==================================================")

    trigger_file = ROOT / ".trigger_string_extraction"
    interval_minutes = 15

    # Run initial cycle immediately
    logger.info("Starting initial DC string extraction cycle...")
    run_single_cycle()

    while True:
        logger.info(f"Cycle complete. Sleeping {interval_minutes} minutes...")
        for _ in range(interval_minutes * 60):
            if trigger_file.exists():
                logger.info("Manual string extraction trigger detected!")
                trigger_file.unlink(missing_ok=True)
                break
            time.sleep(1)

        run_single_cycle()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--once":
        ok = run_single_cycle()
        sys.exit(0 if ok else 1)
    else:
        main()
