"""Expand English contractions in prose, leaving code untouched.

Markdown: skips fenced blocks and `inline code`. HTML: skips <pre>, <code>, <script>, <style>
and tag markup. Prints each change as file:line: before -> after.
"""
import re
import sys

WORDS = {
    "it's": "it is", "that's": "that is", "there's": "there is", "what's": "what is",
    "here's": "here is", "who's": "who is", "let's": "let us",
    "you're": "you are", "we're": "we are", "they're": "they are",
    "you've": "you have", "we've": "we have", "they've": "they have", "i've": "I have",
    "you'll": "you will", "we'll": "we will", "they'll": "they will", "it'll": "it will",
    "you'd": "you would", "we'd": "we would", "they'd": "they would", "i'd": "I would",
    "i'm": "I am",
    "don't": "do not", "doesn't": "does not", "didn't": "did not", "isn't": "is not",
    "aren't": "are not", "wasn't": "was not", "weren't": "were not", "can't": "cannot",
    "won't": "will not", "wouldn't": "would not", "shouldn't": "should not",
    "couldn't": "could not", "hasn't": "has not", "haven't": "have not", "hadn't": "had not",
    "mustn't": "must not", "needn't": "need not",
}
PATTERN = re.compile(
    r"\b(" + "|".join(re.escape(k).replace("'", "['’]") for k in WORDS) + r")\b",
    re.IGNORECASE,
)


def expand(text: str) -> str:
    def repl(m):
        word = m.group(0)
        out = WORDS[word.lower().replace("’", "'")]
        if word[0].isupper():
            out = out[0].upper() + out[1:]
        return out

    return PATTERN.sub(repl, text)


def expand_markdown_line(line: str) -> str:
    parts = re.split(r"(`[^`]*`)", line)
    return "".join(p if p.startswith("`") else expand(p) for p in parts)


def process_markdown(src: str) -> str:
    out, fenced = [], False
    for line in src.split("\n"):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            out.append(line)
            continue
        out.append(line if fenced else expand_markdown_line(line))
    return "\n".join(out)


def process_html(src: str) -> str:
    pieces = re.split(r"(<(pre|code|script|style)\b.*?</\2>|<[^>]+>)", src, flags=re.S)
    out = []
    skip_next = False
    for p in pieces:
        if skip_next:
            skip_next = False
            continue
        if p is None:
            continue
        if re.match(r"<(pre|code|script|style)\b", p):
            out.append(p)
            skip_next = True
        elif p.startswith("<"):
            out.append(p)
        else:
            out.append(expand(p))
    return "".join(out)


for path in sys.argv[1:]:
    src = open(path).read()
    new = process_html(src) if path.endswith(".html") else process_markdown(src)
    if new != src:
        for n, (a, b) in enumerate(zip(src.split("\n"), new.split("\n")), 1):
            if a != b:
                print(f"{path}:{n}: {a.strip()[:80]} -> {b.strip()[:80]}")
        open(path, "w").write(new)
