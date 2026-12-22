"""Optional local Chromium acceptance test and real screenshots."""

import os
from pathlib import Path

from playwright.sync_api import sync_playwright


def main():
    path = Path("docs/benchmarks")
    offline = os.getenv("APP_OFFLINE", "")
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=os.getenv("CHROMIUM_PATH"))
        page = browser.new_page(viewport=dict(width=1440, height=960))
        errors = []
        page.on("pageerror", lambda err: errors.append(str(err)))
        page.set_default_timeout(15000)
        page.goto(os.environ["APP_BROWSER_URL"])
        page.wait_for_selector("#cards article")
        page.wait_for_function(
            "document.querySelector('#status').textContent.includes('Warehouse')"
        )

        def capture(name):
            if not offline:
                page.screenshot(path=path / f"return-risk-{name}.png")

        capture("tower")
        page.get_by_text("VND", exact=True).first.click()
        page.select_option("#dimension", "seller")
        page.click('[data-tab="1"]')
        page.wait_for_selector("#list button")
        capture("queue")
        page.click("#next")
        page.wait_for_function("document.querySelector('#page').textContent.startsWith('2 /')")
        page.click("#list button")
        page.click("#what")
        page.fill('input[name="qty"]', "4")
        page.click("#scenario button")
        page.wait_for_selector("#result b")
        page.wait_for_selector("#metrics table")
        capture("proof")
        page.select_option('select[name="when"]', "new")
        with page.expect_response(lambda r: "/simulate" in r.url) as response:
            page.click("#scenario button")
        assert response.value.ok
        page.click("#inspect")
        if offline in ("both", "trino"):
            page.wait_for_function("document.querySelector('#snap').textContent.includes('Trino')")
        else:
            page.wait_for_selector("#snap table")
        page.select_option("#run", index=1)
        page.wait_for_function("document.querySelector('#message').textContent.includes('Dataset')")
        page.click('[data-tab="0"]')
        page.wait_for_selector("#cards article")
        page.set_viewport_size(dict(width=390, height=844))
        page.wait_for_function("document.body.scrollWidth<=innerWidth")
        assert not errors, errors
        print("UI checks passed", offline or "online")
        browser.close()


if __name__ == "__main__":
    main()
