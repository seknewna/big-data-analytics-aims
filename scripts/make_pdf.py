"""Turn the built site's single printable page into a PDF of the whole course.

Run after `mkdocs build`:
    pip install playwright && playwright install --with-deps chromium
    python scripts/make_pdf.py
The PDF is written to site/assets/big-data-analytics-with-python.pdf, so it is published with the site.
"""
import functools
import http.server
import threading
from pathlib import Path
from playwright.sync_api import sync_playwright

SITE = Path(__file__).resolve().parent.parent / "site"
OUT = SITE / "assets" / "big-data-analytics-with-python.pdf"

# Serve the built site locally, so the page loads its styles, maths and diagrams like on the web
class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):        # keep the build log short
        pass

handler = functools.partial(QuietHandler, directory=str(SITE))
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{server.server_address[1]}/print_page/"

with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()
    import os
    local = os.environ.get("BDA_LOCAL_LIBS")          # offline testing only; unset on GitHub
    if local:
        page.route("**/mathjax@3.2.2/es5/**", lambda r: r.fulfill(path=f"{local}/mj/package/es5/" + r.request.url.split("/es5/")[1]))
        page.route("**/unpkg.com/mermaid@11/**", lambda r: r.fulfill(path=f"{local}/mm/package/dist/mermaid.min.js"))
    page.goto(url, wait_until="networkidle", timeout=120_000)
    # Wait until the formulas are typeset (MathJax), then give diagrams a moment to draw
    page.evaluate("() => (window.MathJax && MathJax.startup) ? MathJax.startup.promise : null")
    # Open the collapsed "Answer to question" boxes, so the answers are printed too
    page.evaluate("() => document.querySelectorAll('details').forEach(d => d.open = true)")
    page.evaluate("() => (window.MathJax && MathJax.typesetPromise) ? MathJax.typesetPromise() : null")
    page.wait_for_timeout(3000)
    page.emulate_media(media="print")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    page.pdf(
        path=str(OUT), format="A4", print_background=True,
        margin={"top": "18mm", "bottom": "18mm", "left": "15mm", "right": "15mm"},
    )
    browser.close()
server.shutdown()
print(f"PDF written to {OUT} ({OUT.stat().st_size / 1e6:.1f} MB)")
