"""Assemble site/docs/index.html from the reference markdown parts."""
import html
import re
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from md2html import convert  # noqa: E402

D = os.path.dirname(os.path.abspath(__file__)) + "/"
PAGE = os.path.join(D, "..", "site", "docs", "index.html")

PARTS = [
    "ref-core-1.md",
    "ref-connectors-intro.md",
    "ref-kafka.md",
    "ref-messaging.md",
    "ref-pg-mongo.md",
    "ref-lakehouse.md",
    "ref-core-2.md",
    "ref-core-3.md",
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

EXTRA_CSS = """
    .breadcrumb { font-size: 12px; color: var(--muted); margin-bottom: 12px; }
    .breadcrumb a { color: var(--muted); }
    .docs-content .lede { max-width: 740px; color: var(--muted); margin-bottom: 8px; }
    .table-scroll { max-width: 100%; overflow-x: auto; margin: 14px 0 18px; }
    .table-scroll .config-table { margin: 0; }
    .docs-content .note {
      margin: 14px 0;
      padding: 10px 14px;
      border-left: 2px solid var(--accent);
      background: var(--surface);
    }
    .docs-content ul, .docs-content ol { margin: 10px 0 14px; padding-left: 22px; }
    .docs-content li + li { margin-top: 6px; }
    .facts {
      display: grid;
      grid-template-columns: max-content minmax(0, 1fr);
      gap: 4px 16px;
      max-width: 740px;
      margin: 12px 0 16px;
      font-size: 14px;
    }
    .facts dt {
      font-family: var(--font-mono);
      font-size: 11px;
      letter-spacing: 0.12em;
      text-transform: uppercase;
      color: var(--muted);
      padding-top: 3px;
    }
    .facts dd { margin: 0; }
    .config-table td:not(:last-child) code { white-space: nowrap; }
"""

INTRO = """<nav class="breadcrumb" aria-label="Breadcrumb"><a href="../">Home</a> <span aria-hidden="true">&rsaquo;</span> <span>Docs</span></nav>
<h1 class="docs-title">LaminarDB reference</h1>
<p class="lede">How to install LaminarDB, connect to it, configure the server and every connector, and run it in production. It describes the latest release; the <a href="https://github.com/laminardb/laminardb/blob/main/CHANGELOG.md">changelog</a> lists what each release changed, and the <a href="https://github.com/laminardb/laminardb/blob/main/docs/SQL_REFERENCE.md">SQL reference</a> covers the query language.</p>
"""

FOOTER = """  <footer class="site-footer">
    <div class="wrap">
      <p>laminardb / Streaming SQL / Apache-2.0</p>
      <nav aria-label="Footer">
        <ul>
          <li><a href="https://github.com/laminardb/laminardb">Source code</a></li>
          <li><a href="../">Home</a></li>
          <li><a href="../api/laminar_db/">API reference</a></li>
          <li><a href="https://github.com/laminardb/laminardb/releases/latest">Latest release</a></li>
          <li><a href="https://github.com/laminardb/laminardb/blob/main/CONTRIBUTING.md">Contributing</a></li>
        </ul>
      </nav>
    </div>
  </footer>
"""


def main() -> None:
    page = open(PAGE).read()
    head = page[: page.index('  <div class="docs-layout">')]
    script = page[page.index('  <script src="../js/main.js" defer></script>'):]

    desc = ("Install, connect, configure and run LaminarDB in production: server settings, "
            "every connector option, delivery guarantees, metrics, upgrades and the REST API.")
    head = re.sub(r'<title>.*?</title>', '<title>Reference — LaminarDB</title>', head)
    head = re.sub(r'(<meta name="description" content=")[^"]*', r'\g<1>' + desc, head)
    head = re.sub(r'(<meta property="og:description" content=")[^"]*', r'\g<1>' + desc, head)
    head = re.sub(r'(<meta property="og:title" content=")[^"]*', r'\g<1>LaminarDB reference', head)
    head = re.sub(r'("headline": ")[^"]*', r'\g<1>LaminarDB reference', head)
    head = re.sub(r'("description": "Configuration reference)[^"]*', '"description": "' + desc, head)
    head = re.sub(r'("dateModified": ")[^"]*', r'\g<1>2026-12-17', head)
    first_extra = head.find("\n    .breadcrumb {")
    if first_extra != -1:
        head = head[:first_extra] + head[head.index("  </style>"):]
    head = head.replace("  </style>", EXTRA_CSS + "  </style>", 1)

    missing = [p for p in PARTS if not __import__("os").path.exists(D + p)]
    if missing:
        sys.exit(f"missing parts: {missing}")
    body = "\n".join(convert(open(D + p).read()) for p in PARTS)

    ids = set(re.findall(r'id="([^"]+)"', body))
    for _, items in SIDEBAR:
        for ident, _ in items:
            if ident not in ids:
                sys.exit(f"sidebar target missing: {ident}")
    for ref in set(re.findall(r'href="#([^"]+)"', body)):
        if ref not in ids:
            print(f"warning: broken in-page link #{ref}", file=sys.stderr)

    side = ['  <div class="docs-layout">', "",
            '    <aside class="docs-sidebar" aria-label="Documentation navigation">']
    for group, items in SIDEBAR:
        side.append(f"      <h4>{html.escape(group)}</h4>")
        side += [f'      <a href="#{i}">{html.escape(t)}</a>' for i, t in items]
    side.append("    </aside>")

    out = (head + "\n".join(side) + "\n\n    <main class=\"docs-content\" id=\"main\">\n      <article>\n"
           + INTRO + body + "\n      </article>\n    </main>\n  </div>\n\n" + FOOTER + "\n" + script)
    open(PAGE, "w").write(out)
    print(f"wrote {PAGE}: {len(out.splitlines())} lines, {len(ids)} ids")


if __name__ == "__main__":
    main()
