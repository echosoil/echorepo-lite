"""The grouped download menu retains every canonical download target."""
from html.parser import HTMLParser
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = ROOT / "echorepo/templates"


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.links.append(dict(attrs))


def test_grouped_download_menu_preserves_all_links():
    env = Environment(
        loader=FileSystemLoader(str(TEMPLATES)),
        autoescape=select_autoescape(["html"]),
    )
    routes = {
        "web.download_canonical_samples": "samples.csv",
        "web.download_canonical_sample_images": "sample_images.csv",
        "web.download_canonical_sample_parameters": "sample_parameters.csv",
        "web.download_canonical_sample_biodiversity": "sample_biodiversity.csv",
        "web.download_canonical_zip": "all.zip",
    }

    def url_for(endpoint, **kwargs):
        filename = (
            kwargs["dataset"] + ".xlsx"
            if endpoint == "web.download_canonical_xlsx"
            else routes[endpoint]
        )
        return "/download/canonical/" + filename

    markup = env.get_template("partials/canonical_download_menu.html").render(
        _=lambda text: text, url_for=url_for
    )
    parser = Links()
    parser.feed(markup)
    expected = [
        f"/download/canonical/{dataset}.{fmt}"
        for dataset in ("samples", "sample_images", "sample_parameters", "sample_biodiversity")
        for fmt in ("csv", "xlsx")
    ] + ["/download/canonical/all.zip"]
    assert [link["href"] for link in parser.links] == expected
    assert markup.count('class="echo-download-row"') == 4
    assert all("dropdown-item" in link["class"].split() for link in parser.links)
    assert all(link["aria-label"] for link in parser.links[:-1])
    assert 'aria-labelledby="canonicalDownloadToggle"' in markup
    assert markup.index("echo-download-divider") < markup.index("echo-download-bundle")
    assert "{% include 'partials/canonical_download_menu.html' %}" in (
        TEMPLATES / "results.html"
    ).read_text(encoding="utf-8")
