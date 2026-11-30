#!/usr/bin/env python3
"""Prevent release/status documentation from becoming authoritative twice."""

from pathlib import Path
import re


REPO = Path(__file__).resolve().parents[1]


def read(path):
    return (REPO / path).read_text(encoding="utf-8")


def main():
    header = read("src/common/version.h")
    version = re.search(
        r'^#define DBMS_VERSION_STRING "([^"]+)"$', header, re.MULTILINE).group(1)
    readme = read("README.md")
    release_notes = read("RELEASE-NOTES.md")
    changelog = read("CHANGELOG.md")
    changelog_archive = read("docs/archive/CHANGELOG.md")
    feature_gaps = read("docs/feature-gaps.md")
    production = read("docs/production-status.md")

    canonical = ("postgresql-18-gap-audit.md", "gap-progress.json",
                 "scripts/check_gap_progress.py")
    for name, document in (("feature-gaps", feature_gaps),
                           ("production-status", production)):
        for marker in canonical:
            assert marker in document, "%s omits %s" % (name, marker)

    # README is an evergreen project entry point, not another release/status
    # snapshot. Actual build/header/changelog/package version checks remain in
    # version_consistency_test.py.
    headings = re.findall(r"^## (.+)$", readme, re.MULTILINE)
    assert headings and headings[0] == "快速开始" and "最近更新" in headings, headings
    introduction, rest = readme.split("## 快速开始", 1)
    quick_start, _ = rest.split("## 最近更新", 1)
    assert "<details" not in introduction + quick_start
    assert "SQL" in introduction and "psql" in introduction
    manual = read("docs/MANUAL.md")
    for anchor, heading in (("编译", "### 编译"), ("运行", "### 运行"),
                            ("first-query", '<a id="first-query"></a>')):
        assert f"(docs/MANUAL.md#{anchor})" in quick_start
        assert heading in manual
    assert "(docs/README.md)" in quick_start
    assert "cmake --build" in manual.split("### 编译", 1)[1].split("### 运行", 1)[0]
    example = manual.split('<a id="first-query"></a>', 1)[1].split('<a id=', 1)[0]
    assert re.search(r"```sql\n.*?SELECT .*?\n```", example, re.S)

    def cards(document):
        return re.findall(r"^<details>\n<summary>(.+)</summary>\n\n([^\n]+)",
                          document, re.MULTILINE)

    latest = cards(readme)
    assert len(latest) == 3, latest
    changelog_cards = cards(changelog)
    assert changelog_cards == latest
    assert readme.count("<details") == readme.count("</details>") == 3
    assert changelog.count("<details") == changelog.count("</details>") == 3
    assert changelog.startswith("# 更新日志\n")
    # Catch reports or older entries accidentally left visible between cards.
    for section in (readme.split("## 最近更新", 1)[1], changelog[len("# 更新日志"):]):
        outside_cards = re.sub(r"^<details>\n.*?^</details>$", "", section, flags=re.M | re.S)
        link = re.fullmatch(r"\[([^\]\n]+)\]\(([^)]+)\)", outside_cards.strip())
        assert link and link.group(2) == "docs/archive/CHANGELOG.md", outside_cards
    for stale_marker in (*canonical, "发行标识为 v", "当前状态（", "性能与并发硬化轮次",
                         "### 并发测试结果", "### 新增功能 (Phase"):
        assert stale_marker not in readme, "README retains %s" % stale_marker
    assert "历史发布快照" in release_notes
    assert "不是当前工作树" in release_notes
    assert "156 个 `*_test.cpp` 测试源" in release_notes
    assert changelog_archive.count("156 个 `*_test.cpp` 测试源") == 2
    assert "历史专题清单" in feature_gaps
    assert "下文所有 PASS 数仅表示" in feature_gaps
    assert "历史证据" in production
    assert "ci.yml.disabled" in production
    assert ("compare/v%s...HEAD" % version) in changelog_archive
    assert ("[%s]:" % version) in changelog_archive

    active_workflows = [path for path in (REPO / ".github/workflows").glob("*")
                        if path.suffix in (".yml", ".yaml")]
    assert active_workflows == [], active_workflows
    print("[DOCUMENTATION STATUS] canonical live ledger; historical baselines labelled")


if __name__ == "__main__":
    main()
