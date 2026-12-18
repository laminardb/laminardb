"""Build the generated regions of site/docs/index.html from the reference markdown parts.

The page's head, styles, header and footer are written by hand, and the brand build rewrites
its logo, so this script replaces only what lies between the docs:sidebar and docs:content
markers. Run it after editing a ref-*.md part and commit the page with the part.
"""
import html
import os
import re
import sys

from checklinks import REPO_URL, target_problem
from md2html import convert

SRC = os.path.dirname(os.path.abspath(__file__))
PAGE = os.path.join(SRC, "..", "site", "docs", "index.html")

PARTS = [
    "ref-getting-started.md",
    "ref-connectors-intro.md",
    "ref-kafka.md",
    "ref-messaging.md",
    "ref-pg-mongo.md",
    "ref-lakehouse.md",
    "ref-operations.md",
    "ref-monitoring-and-embedding.md",
]

SIDEBAR = [
    ("Get started", [
        ("install", "Install"), ("connect", "Connect"), ("config-file", "Configuration file"),
        ("full-example", "Full example"),
    ]),
    ("Configuration", [
        ("server-config", "Server"), ("checkpoint-config", "Checkpoints"),
        ("cluster-config", "Cluster"), ("supervision", "Supervision"),
        ("sources", "Pipeline tables"), ("process-functions", "Process functions"),
        ("ai", "AI functions"), ("cli", "Command line"), ("env-vars", "Environment variables"),
    ]),
    ("Connectors", [
        ("connectors", "Overview"), ("kafka-source", "Kafka"), ("nats-source", "NATS"),
        ("rabbitmq-source", "RabbitMQ"), ("ibmmq-source", "IBM MQ"),
        ("postgres-cdc", "PostgreSQL"), ("mongodb-cdc", "MongoDB"),
        ("delta-source", "Delta Lake"), ("iceberg-source", "Apache Iceberg"),
        ("file-source", "Files"), ("fix-source", "FIX"), ("fpml", "FpML"),
        ("websocket-source", "WebSocket"), ("otel-source", "OpenTelemetry"),
        ("generator-source", "Generator"), ("formats", "Formats"),
        ("object-storage", "Object storage"), ("build-features", "Build features"),
    ]),
    ("Operations", [
        ("production", "Production guide"), ("production-tuning", "Memory"),
        ("security", "Security"), ("cluster-operations", "Cluster operations"),
        ("topology-changes", "Topology changes"), ("upgrades", "Upgrades"),
        ("prometheus", "Monitoring"), ("rest-api", "REST API"), ("hot-reload", "Hot reload"),
        ("delivery", "Delivery guarantees"), ("joins", "Joins"), ("embedded", "Embedding in Rust"),
    ]),
]


def replace_between(page: str, marker: str, content: str) -> str:
    pattern = re.compile(rf"(<!-- {marker} -->\n).*?(^[ \t]*<!-- /{marker} -->)", re.S | re.M)
    if not pattern.search(page):
        sys.exit(f"{PAGE}: missing <!-- {marker} --> markers")
    return pattern.sub(lambda m: m.group(1) + content + m.group(2), page, count=1)


def sidebar() -> str:
    lines = []
    for group, items in SIDEBAR:
        lines.append(f"      <h4>{html.escape(group)}</h4>")
        lines += [f'      <a href="#{ident}">{html.escape(title)}</a>' for ident, title in items]
    return "\n".join(lines) + "\n"


def main() -> None:
    body = "\n".join(
        convert(open(os.path.join(SRC, part), encoding="utf-8").read()) for part in PARTS
    )
    ids = set(re.findall(r'id="([^"]+)"', body))
    targets = [ident for _, items in SIDEBAR for ident, _ in items]
    targets += sorted(set(re.findall(r'href="#([^"]+)"', body)))
    broken = [f"missing anchor #{ident}" for ident in targets if ident not in ids]
    repo_links = sorted({url for url in re.findall(r'href="([^"]+)"', body) if REPO_URL.match(url)})
    broken += [p for p in (target_problem(url, PAGE) for url in repo_links) if p]
    if broken:
        sys.exit("broken links:\n" + "\n".join(broken))

    page = open(PAGE, encoding="utf-8").read()
    page = replace_between(page, "docs:sidebar", sidebar())
    page = replace_between(page, "docs:content", body + "\n")
    with open(PAGE, "w", encoding="utf-8", newline="\n") as out:
        out.write(page)
    print(f"wrote {os.path.normpath(PAGE)}: {len(ids)} anchors")


if __name__ == "__main__":
    main()
