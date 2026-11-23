#!/usr/bin/env python3
"""Repo consistency checks. Stdlib only. Run from anywhere: python3 scripts/check.py

Checks
  1. relative markdown links resolve (links inside code fences are ignored)
  2. every ```python block parses
  3. a pattern's "Used In" and a case's "Patterns Used" list each other
  4. every case has the template's sections, in order
  5. every case/pattern is listed in its domain README and in the root README
  6. no banned stale terms (edit STALE below when something ages out)
"""
import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Order from TEMPLATE.md. The optional section may be omitted.
CASE_SECTIONS = ["Requirements", "Back-of-Envelope Estimation", "High-Level Design", "Low-Level Design",
                 "Observability", "Tradeoffs", "Failure Modes", "Feedback Loop & Improvements",
                 "Patterns Used", "Interview Tips"]
CASE_OPTIONAL = {"Feedback Loop & Improvements"}

STALE = [r"claude-(?:sonnet|opus|haiku)-4", r"gpt-4o"]  # superseded model ids

FENCE = re.compile(r"```.*?```", re.S)
LINK = re.compile(r"\]\(([^)\s]+)\)")
errors = []


def rel(p):
    return Path(p).relative_to(ROOT)


def err(path, msg):
    errors.append(f"{rel(path)}: {msg}")


def section_links(path, heading):
    """Directories linked from `## heading` (up to the next '---'), or None if the section is missing."""
    m = re.search(rf"^## {re.escape(heading)}\n(.*?)^---$", path.read_text(), re.M | re.S)
    if not m:
        return None
    return {(path.parent / t).resolve() for t in LINK.findall(m.group(1))}


mds = sorted(p for p in ROOT.rglob("*.md") if not any(part.startswith(".") for part in p.relative_to(ROOT).parts))

# 1, 2, 6: links, python, stale terms
for p in mds:
    text = p.read_text()
    for target in LINK.findall(FENCE.sub("", text)):
        if re.match(r"[a-zA-Z][a-zA-Z0-9+.-]*:", target) or target.startswith("#"):
            continue
        if not (p.parent / target.split("#")[0]).resolve().exists():
            err(p, f"broken link {target}")
    for i, block in enumerate(re.findall(r"```python\n(.*?)```", text, re.S), 1):
        try:
            ast.parse(block)
        except SyntaxError as e:
            err(p, f"python block {i}: {e.msg} (line {e.lineno})")
    for pattern in STALE:
        for m in re.finditer(pattern, text, re.I):
            err(p, f"stale term '{m.group(0)}'")

cases = sorted(ROOT.glob("*/cases/*/README.md"))
patterns = sorted(ROOT.glob("*/patterns/*/README.md"))

# 3: pattern <-> case links agree
used_in = {p: section_links(p, "Used In") for p in patterns}
uses = {c: section_links(c, "Patterns Used") for c in cases}
for p, links in used_in.items():
    if links is None:
        err(p, "missing '## Used In'")
        continue
    for c in links:
        back = uses.get(c / "README.md")
        if back is None or p.parent not in back:
            err(p, f"lists {rel(c)} but that case does not link back under 'Patterns Used'")
for c, links in uses.items():
    if links is None:
        err(c, "missing '## Patterns Used'")
        continue
    for p in links:
        fwd = used_in.get(p / "README.md")
        if fwd is None or c.parent not in fwd:
            err(c, f"lists {rel(p)} but that pattern does not list it under 'Used In'")

# 4: case sections, in template order
for c in cases:
    heads = re.findall(r"^## (.+)$", FENCE.sub("", c.read_text()), re.M)
    unknown = [h for h in heads if h not in CASE_SECTIONS]
    missing = [s for s in CASE_SECTIONS if s not in heads and s not in CASE_OPTIONAL]
    if unknown:
        err(c, f"unexpected sections {unknown}")
    if missing:
        err(c, f"missing sections {missing}")
    known = [CASE_SECTIONS.index(h) for h in heads if h in CASE_SECTIONS]
    if known != sorted(known):
        err(c, "sections out of template order")

# 5: indexes list every case and pattern
for p in cases + patterns:
    domain, kind, name = p.relative_to(ROOT).parts[:3]
    for index, needle in ((ROOT / domain / "README.md", f"./{kind}/{name}/"),
                          (ROOT / "README.md", f"./{domain}/{kind}/{name}/")):
        if needle not in index.read_text():
            err(index, f"does not link {needle}")

if errors:
    print("\n".join(sorted(set(errors))))
    print(f"\n{len(set(errors))} problem(s) in {len(mds)} markdown files")
    sys.exit(1)
print(f"OK: {len(mds)} markdown files, {len(cases)} cases, {len(patterns)} patterns")
