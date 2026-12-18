"""Check relative links, and links to this repository on GitHub, in the given markdown files.

Exits non-zero when a linked file or heading anchor does not exist.
"""
import functools
import os
import re
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
REPO_URL = re.compile(r"https://github\.com/laminardb/laminardb/(?:blob|tree)/main/")
FENCED = re.compile(r"```.*?```", re.S)


def slug(text: str) -> str:
    text = re.sub(r"`", "", text.strip().lower())
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


@functools.lru_cache(maxsize=None)
def anchors(path: str) -> frozenset[str]:
    text = open(path, encoding="utf-8").read()
    out, seen = set(re.findall(r'<a (?:name|id)="([^"]+)"', text)), {}
    for m in re.finditer(r"^#{1,6} (.*)$", FENCED.sub("", text), re.M):
        base = slug(re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", m.group(1)))
        n = seen.get(base, 0)
        out.add(base if n == 0 else f"{base}-{n}")
        seen[base] = n + 1
    return frozenset(out)


def target_problem(target: str, source: str) -> str | None:
    """Say why a link to `target` from the file `source` is broken, or return None."""
    in_repo = REPO_URL.match(target)
    if in_repo:
        base, target = ROOT, target[in_repo.end():]
    elif re.match(r"[a-z]+:", target):
        return None
    else:
        base = os.path.dirname(source)
    file_part, _, frag = target.partition("#")
    dest = os.path.normpath(os.path.join(base, file_part)) if file_part else source
    if not os.path.exists(dest):
        return f"missing file {target}"
    if frag and dest.endswith(".md") and frag not in anchors(dest):
        return f"missing anchor {target}"
    return None


def problems(rel: str) -> list[str]:
    path = os.path.join(ROOT, rel)
    targets = LINK.findall(FENCED.sub("", open(path, encoding="utf-8").read()))
    return [f"{rel}: {p}" for p in (target_problem(t, path) for t in targets) if p]


if __name__ == "__main__":
    bad = [line for rel in sys.argv[1:] for line in problems(rel)]
    print("\n".join(bad + [f"{len(bad)} problems"]))
    sys.exit(1 if bad else 0)
