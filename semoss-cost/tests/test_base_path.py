import re
import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from test_embedding import build
from test_platform_api import ORIGIN, login

from semoss_cost.embedding import base_path, through_proxy
from semoss_cost.platform import STATIC

PAGES = (
    "platform-login.html",
    "platform.html",
    "platform-user.html",
    "platform-embed.html",
    "reports.html",
)
ROOT_LINK = re.compile(r'\b(?:href|src)="/(?!/)')
LINK_TARGET = re.compile(r'\b(?:href|src)="(/(?!/)[^"]*)"')


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("", ""),
        ("/", ""),
        ("  ", ""),
        ("/cost", "/cost"),
        ("/cost/", "/cost"),
        ("/semoss/cost", "/semoss/cost"),
        ("/a.b_c-d~e", "/a.b_c-d~e"),
    ],
)
def test_a_plain_base_path_is_accepted_and_normalized(raw: str, expected: str) -> None:
    assert base_path(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "cost",
        "//cost",
        "/co st",
        "/..",
        "/.",
        "/a/../b",
        "/a//b",
        "/a?x=1",
        "/a#top",
        '/"><script>',
        "/cost'",
        "/a/b/c/d/e",
        "/" + "x" * 65,
        "https://example.com/cost",
    ],
)
def test_an_unsafe_base_path_is_refused(raw: str) -> None:
    with pytest.raises(ValueError, match="SEMOSS_COST_BASE_PATH"):
        base_path(raw)


def test_the_setting_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SEMOSS_COST_BASE_PATH", raising=False)
    assert base_path() == ""
    monkeypatch.setenv("SEMOSS_COST_BASE_PATH", "/cost/")
    assert base_path() == "/cost"


def test_pages_are_sent_as_written_without_a_prefix() -> None:
    for name in PAGES:
        text = (STATIC / name).read_text(encoding="utf-8")
        assert through_proxy(text, "") == text


def test_every_root_link_in_every_page_gets_the_prefix_and_scripts_are_told() -> None:
    for name in PAGES:
        text = (STATIC / name).read_text(encoding="utf-8")
        assert ROOT_LINK.search(text), name
        shown = through_proxy(text, "/cost")
        targets = LINK_TARGET.findall(shown)
        assert targets and all(item.startswith("/cost/") for item in targets), name
        assert shown.count('<meta name="cost-base" content="/cost">') == 1, name


def test_the_rewrite_leaves_other_links_alone_and_needs_the_charset_tag() -> None:
    html = (
        '<meta charset="utf-8"><a href="#top">x</a><a href="//other.example/x">y</a>'
        '<a href="page">z</a><a href="/a">q</a>'
    )
    shown = through_proxy(html, "/cost")
    assert 'href="#top"' in shown and 'href="//other.example/x"' in shown
    assert 'href="page"' in shown and 'href="/cost/a"' in shown
    with pytest.raises(ValueError, match="charset"):
        through_proxy("<html></html>", "/cost")


def test_served_under_a_prefix_the_pages_cookies_and_redirects_follow_it(tmp_path: Path) -> None:
    app = build(tmp_path / "a.db", url_prefix="/cost")
    with TestClient(app, base_url=ORIGIN) as client:
        # the proxy removes /cost, so the add-on still answers at its own root
        home = client.get("/")
        assert home.status_code == 200
        assert 'href="/cost/platform.css"' in home.text
        assert 'src="/cost/platform-login.js"' in home.text
        assert '<meta name="cost-base" content="/cost">' in home.text
        assert "frame-ancestors 'none'" in home.headers["content-security-policy"]
        assert "base-uri 'none'" in home.headers["content-security-policy"]
        assert client.get("/platform.js").status_code == 200
        assert client.get("/embed/applications").status_code == 200
        redirect = client.get("/admin", follow_redirects=False)
        assert (redirect.status_code, redirect.headers["location"]) == (303, "/cost/")
        signed = client.post("/platform/login", json={"username": "alice", "password": "test-only"})
        assert "path=/cost" in signed.headers["set-cookie"].lower()
        assert "path=/;" not in signed.headers["set-cookie"].lower()
        # The browser would send the cookie to /cost/...; the test client talks to the
        # add-on behind the proxy, so it sends the same cookie by hand.
        held = next(iter(client.cookies.jar))
        headers = {
            "X-Cost-CSRF": signed.json()["csrf"],
            "Origin": ORIGIN,
            "Cookie": f"{held.name}={held.value}",
        }
        admin = client.get("/admin", headers=headers)
        assert 'src="/cost/platform.js"' in admin.text
        out = client.delete("/platform/session", headers=headers)
        assert "path=/cost" in out.headers["set-cookie"].lower()


def test_without_a_prefix_nothing_changes(tmp_path: Path) -> None:
    with TestClient(build(tmp_path / "a.db"), base_url=ORIGIN) as client:
        home = client.get("/")
        assert home.text == (STATIC / "platform-login.html").read_text(encoding="utf-8")
        assert "cost-base" not in home.text
        assert client.get("/admin", follow_redirects=False).headers["location"] == "/"
        signed = client.post("/platform/login", json={"username": "alice", "password": "test-only"})
        assert "path=/;" in signed.headers["set-cookie"].lower()
        login(client, "alice")


def test_the_prefix_can_come_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SEMOSS_COST_BASE_PATH", "/cost")
    with TestClient(build(tmp_path / "a.db"), base_url=ORIGIN) as client:
        assert 'href="/cost/platform.css"' in client.get("/").text
    with pytest.raises(ValueError, match="SEMOSS_COST_BASE_PATH"):
        build(tmp_path / "b.db", url_prefix="/a/../b")


SCRIPT = """
import { pathToFileURL } from "node:url";
const meta = process.argv[3];
globalThis.document = {
  querySelector: () => (meta ? { content: meta } : null),
  getElementById: () => null,
};
globalThis.location = { pathname: process.argv[4] };
const shared = await import(pathToFileURL(process.argv[2]).href);
console.log(JSON.stringify([
  shared.BASE,
  shared.through("/platform/session"),
  shared.through("platform/session"),
  shared.route(),
]));
"""


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_the_scripts_send_root_paths_through_the_prefix_and_read_their_own_route(
    tmp_path: Path,
) -> None:
    script = tmp_path / "probe.mjs"
    script.write_text(SCRIPT, encoding="utf-8")
    shared = str(STATIC / "shared.js")

    def probe(meta: str, path: str) -> str:
        return subprocess.run(
            ["node", str(script), shared, meta, path],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    assert (
        probe("/cost", "/cost/admin")
        == '["/cost","/cost/platform/session","platform/session","/admin"]'
    )
    assert probe("", "/admin") == '["","/platform/session","platform/session","/admin"]'
    assert (
        probe("/a/b", "/a/b/my-costs")
        == '["/a/b","/a/b/platform/session","platform/session","/my-costs"]'
    )
