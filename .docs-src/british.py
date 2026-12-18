"""Convert American spellings to British in prose, leaving code, URLs and proper names alone.

Markdown: skips fenced blocks, `inline code` and link targets. HTML: skips <pre>, <code>,
<script>, <style> and tag markup. Prints each changed line.
"""
import re
import sys

STEMS = {
    "behavior": "behaviour", "color": "colour", "honor": "honour", "favor": "favour",
    "neighbor": "neighbour", "labor": "labour", "center": "centre", "fiber": "fibre",
    "catalog": "catalogue", "analog": "analogue", "dialog": "dialogue",
    "gray": "grey", "artifact": "artefact", "defense": "defence", "offense": "offence",
    "fulfill": "fulfil", "acknowledgment": "acknowledgement",
    "canceled": "cancelled", "canceling": "cancelling", "labeled": "labelled",
    "labeling": "labelling", "modeled": "modelled", "modeling": "modelling",
    "signaled": "signalled", "signaling": "signalling", "traveled": "travelled",
    "license": "licence", "licenses": "licences",
}
IZE = re.compile(
    r"\b(initiali|seriali|deseriali|optimi|normali|recogni|authori|summari|minimi|maximi|"
    r"materiali|organi|reali|speciali|standardi|synchroni|prioriti|categori|utili|"
    r"customi|visuali|finali|parameteri|randomi|tokeni|canonicali|centrali|generali|"
    r"memori|capitali|stabili|neutrali|emphasi|apologi|critici|saniti|amorti|"
    r"anonymi|characteri|containeri|decentrali|equali|harmoni|itemi|legali|"
    r"locali|globali|mobili|moneti|personali|polari|producti|quanti|"
    r"regulari|re-initiali|reorgani|scrutini|summari|symboli|theori|vectori)"
    r"z(e|es|ed|ing|ation|ations|er|ers|able)\b",
    re.IGNORECASE,
)
ANALYZE = re.compile(r"\b(analy|paraly|cataly)z(e|es|ed|ing|er|ers)\b", re.IGNORECASE)
PROTECT = [
    "Unity Catalog", "Data Catalog", "Glue Catalog", "Apache License", "MIT License",
    "Public License", "Open Font License", "BSD License", "EXPLAIN ANALYZE", "ANALYZE",
    "Authorization", "MATERIALIZED", "Center for", "license-file", "LICENSE",
]


def case_like(src: str, out: str) -> str:
    if src.isupper():
        return out.upper()
    if src[0].isupper():
        return out[0].upper() + out[1:]
    return out


def british(text: str) -> str:
    keep = []

    def hide(m):
        keep.append(m.group(0))
        return f"\x00{len(keep) - 1}\x00"

    for phrase in PROTECT:
        text = re.sub(re.escape(phrase), hide, text, flags=re.I if " " in phrase else 0)
    text = re.sub(r"\b[\w.]*_[\w.]*\b|\b\w+\.\w+\b", hide, text)  # identifiers and dotted keys
    for us, gb in STEMS.items():
        text = re.sub(rf"\b{us}(s?)\b", lambda m, gb=gb: case_like(m.group(0), gb + m.group(1)), text, flags=re.I)
    text = IZE.sub(lambda m: case_like(m.group(0), m.group(0)[: -len(m.group(2)) - 1] + "s" + m.group(2)), text)
    text = ANALYZE.sub(lambda m: case_like(m.group(0), m.group(1) + "s" + m.group(2)), text)
    return re.sub(r"\x00(\d+)\x00", lambda m: keep[int(m.group(1))], text)


def markdown_line(line: str) -> str:
    parts = re.split(r"(`[^`]*`|\]\([^)]*\)|<[^>]+>|https?://\S+)", line)
    return "".join(p if re.match(r"`|\]\(|<|https?://", p) else british(p) for p in parts)


def process_markdown(src: str) -> str:
    out, fenced = [], False
    for line in src.split("\n"):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            out.append(line)
            continue
        out.append(line if fenced else markdown_line(line))
    return "\n".join(out)


def process_html(src: str) -> str:
    pieces = re.split(r"(<(?:pre|code|script|style)\b.*?</(?:pre|code|script|style)>|<[^>]+>)", src, flags=re.S)
    return "".join(p if p.startswith("<") else british(p) for p in pieces)


for path in [a for a in sys.argv[1:] if not a.startswith("--")]:
    src = open(path).read()
    new = process_html(src) if path.endswith(".html") else process_markdown(src)
    new = re.sub(r"\b(Unity|Glue Data|Data)(\s+)Catalogue", r"\1\2Catalog", new)
    if new != src:
        for n, (a, b) in enumerate(zip(src.split("\n"), new.split("\n")), 1):
            if a != b:
                print(f"{path}:{n}: {b.strip()[:150]}")
        if "--dry" not in sys.argv:
            open(path, "w").write(new)
