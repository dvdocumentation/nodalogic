"""Fetch versioned browser assets during the image build."""

from pathlib import Path
import re
from urllib.request import urlopen


urls = {
    url
    for template in Path("templates").rglob("*.html")
    for url in re.findall(r"asset_url\('(https://cdn\.jsdelivr\.net/[^']+)'\)", template.read_text(encoding="utf-8"))
}
icons = "https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.0/font/fonts"
prism = "https://cdn.jsdelivr.net/npm/prismjs@1.29.0/components"
urls.update({
    f"{icons}/bootstrap-icons.woff",
    f"{icons}/bootstrap-icons.woff2",
    f"{prism}/prism-python.min.js",
})
for url in sorted(urls):
    path = Path("static/vendor") / url.removeprefix("https://")
    path.parent.mkdir(parents=True, exist_ok=True)
    with urlopen(url, timeout=30) as response:
        path.write_bytes(response.read())
