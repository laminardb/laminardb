"""Minimal Markdown subset to HTML for the site reference page.

Supports: ## / ### / #### headings with optional {#id}, paragraphs, fenced code with an
optional label (```toml title="..."), pipe tables, - lists, 1. lists, > notes, inline code,
**bold**, *em*, [text](url). Raw lines starting with '<' pass through unchanged.
"""
import html
import re
import sys

INLINE_CODE = re.compile(r"`([^`]+)`")
LINK = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
BOLD = re.compile(r"\*\*([^*]+)\*\*")
EM = re.compile(r"(?<![*\w])\*([^*\s][^*]*)\*(?![*\w])")


def inline(text: str) -> str:
    codes = []

    def keep(m):
        codes.append("<code>" + html.escape(m.group(1), quote=False) + "</code>")
        return f"\x00{len(codes) - 1}\x00"

    text = INLINE_CODE.sub(keep, text)
    text = html.escape(text, quote=False)
    text = LINK.sub(lambda m: f'<a href="{m.group(2)}">{m.group(1)}</a>', text)
    text = BOLD.sub(r"<strong>\1</strong>", text)
    text = EM.sub(r"<em>\1</em>", text)
    return re.sub(r"\x00(\d+)\x00", lambda m: codes[int(m.group(1))], text)


def heading(line: str) -> str:
    m = re.match(r"(#{2,4}) (.*?)(?: \{#([a-z0-9-]+)\})?$", line)
    level = len(m.group(1))
    ident = f' id="{m.group(3)}"' if m.group(3) else ""
    return f"<h{level}{ident}>{inline(m.group(2))}</h{level}>"


def table(rows: list[str]) -> str:
    cells = [
        [c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", r.strip().strip("|"))]
        for r in rows
    ]
    head, body = cells[0], cells[2:]
    out = ['<div class="table-scroll"><table class="config-table">', "<thead><tr>"]
    out += [f'<th scope="col">{inline(c)}</th>' for c in head]
    out.append("</tr></thead><tbody>")
    for r in body:
        tds = []
        for i, c in enumerate(r):
            cls = ' class="field-name"' if i == 0 and c.startswith("`") else ""
            tds.append(f"<td{cls}>{inline(c)}</td>")
        out.append("<tr>" + "".join(tds) + "</tr>")
    out.append("</tbody></table></div>")
    return "\n".join(out)


def convert(src: str) -> str:
    lines = src.splitlines()
    out, i = [], 0
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
        elif line.startswith("```"):
            m = re.match(r'```(\w*)(?: title="([^"]*)")?', line)
            lang, title = m.group(1), m.group(2)
            body = []
            i += 1
            while not lines[i].startswith("```"):
                body.append(lines[i])
                i += 1
            i += 1
            code = html.escape("\n".join(body), quote=False)
            cls = f' class="language-{lang}"' if lang else ""
            header = f'<div class="toml-header">{html.escape(title)}</div>' if title else ""
            out.append(f'<div class="toml-block">{header}<pre><code{cls}>{code}</code></pre></div>')
        elif line.startswith("#"):
            out.append(heading(line))
            i += 1
        elif line.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                rows.append(lines[i])
                i += 1
            out.append(table(rows))
        elif line.startswith("<"):
            out.append(line)
            i += 1
        elif re.match(r"(- |\d+\. )", line):
            ordered = not line.startswith("- ")
            items = []
            while i < len(lines) and (re.match(r"(- |\d+\. )", lines[i]) or lines[i].startswith("  ")):
                if re.match(r"(- |\d+\. )", lines[i]):
                    items.append(re.sub(r"^(- |\d+\. )", "", lines[i]))
                else:
                    items[-1] += " " + lines[i].strip()
                i += 1
            tag = "ol" if ordered else "ul"
            out.append(f"<{tag}>" + "".join(f"<li>{inline(t)}</li>" for t in items) + f"</{tag}>")
        elif re.match(r"\*\*[^*]+:\*\* ", line):
            facts = []
            while i < len(lines) and re.match(r"\*\*[^*]+:\*\* ", lines[i]):
                m = re.match(r"\*\*([^*]+):\*\* (.*)", lines[i])
                facts.append(f"<dt>{inline(m.group(1))}</dt><dd>{inline(m.group(2))}</dd>")
                i += 1
            out.append('<dl class="facts">' + "".join(facts) + "</dl>")
        elif line.startswith("> "):
            para = []
            while i < len(lines) and lines[i].startswith("> "):
                para.append(lines[i][2:])
                i += 1
            out.append(f'<p class="note">{inline(" ".join(para))}</p>')
        else:
            para = []
            while i < len(lines) and lines[i].strip() and not re.match(r"(#|\||```|<|- |\d+\. |> |\*\*[^*]+:\*\* )", lines[i]):
                para.append(lines[i])
                i += 1
            out.append(f"<p>{inline(' '.join(para))}</p>")
    return "\n".join(out)


if __name__ == "__main__":
    sys.stdout.write(convert(open(sys.argv[1]).read()))
