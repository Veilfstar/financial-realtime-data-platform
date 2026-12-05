"""Render all five local Superset dashboards and collect browser query or panel failures."""

import argparse
import json
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "infra"))
from make_env import read_env


PAGES = ("card-trade", "card-risk", "portfolio-health-dashboard", "delinquency-par-dashboard",
         "repayment-behavior-dashboard")
EXPECTED_PANELS = dict(zip(PAGES, (8, 6, 14, 11, 15), strict=True))
QUERY_PATHS = ("/api/v1/chart/data", "/superset/explore_json")


def check(page, slug, capture):
    failures = []
    responses = []

    def handle(response):
        if any(path in response.url for path in QUERY_PATHS):
            responses.append(response.status)
            if response.status >= 400:
                failures.append(f"Chart HTTP {response.status}")

    def handle_page_error(error):
        failures.append(str(error))

    page.on("response", handle)
    page.on("pageerror", handle_page_error)
    try:
        page.goto(f"http://127.0.0.1:18088/superset/dashboard/{slug}/", wait_until="networkidle", timeout=70_000)
        panels = page.locator(".dashboard-component-chart-holder")
        panels.first.wait_for(timeout=20_000)
        page.wait_for_load_state("networkidle", timeout=70_000)
        count = panels.count()
        if count != EXPECTED_PANELS[slug]:
            failures.append(f"Expected {EXPECTED_PANELS[slug]} panels, rendered {count}")
        for panel in panels.all():
            text = panel.inner_text(timeout=5_000)
            if any(message in text for message in ("Unexpected error", "MySQL Error", "PostgreSQL Error",
                                                   "Trino Error", "Error loading chart", "Network error")):
                failures.append(text.splitlines()[0])
        if capture:
            page.screenshot(path=str(capture / f"{slug}.png"))
        return {"dashboard": slug, "panels": count, "query_responses": len(responses),
                "failures": [str(failure) for failure in failures]}
    finally:
        page.remove_listener("response", handle)
        page.remove_listener("pageerror", handle_page_error)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--capture", type=Path)
    args.add_argument("--slug", choices=PAGES, action="append")
    options = args.parse_args()
    if options.capture:
        options.capture.mkdir(parents=True, exist_ok=True)
    env = read_env(ROOT / "extensions" / "loan-analytics" / ".env")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True, executable_path=os.getenv("FINANCIAL_CHROMIUM_EXECUTABLE"))
        page = browser.new_page(viewport={"width": 1536, "height": 2500})
        page.goto("http://127.0.0.1:18088/login/")
        page.locator("#username").fill(env["SUPERSET_ADMIN_USERNAME"])
        page.locator("#password").fill(env["SUPERSET_ADMIN_PASSWORD"])
        page.locator('input[type="submit"], button[type="submit"]').first.click()
        page.wait_for_url(lambda url: "/login/" not in url)
        reports = [check(page, slug, options.capture) for slug in (options.slug or PAGES)]
        for report in reports:
            print(json.dumps(report))
        browser.close()
    if any(report["failures"] or report["query_responses"] < report["panels"] for report in reports):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
