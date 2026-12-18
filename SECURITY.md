# Security Policy

## Supported Versions

Pre-1.0, only the latest minor receives fixes.

| Version | Supported |
|---------|-----------|
| 0.30.x | Yes |
| < 0.30 | No |

## Reporting a Vulnerability

Please report security vulnerabilities by emailing **security@laminardb.io**.

**Do NOT open a public GitHub issue for security vulnerabilities.**

We will:
- Acknowledge receipt within 48 hours
- Provide a detailed response within 7 days
- Work with you to understand and address the issue
- Credit you in the security advisory (unless you prefer otherwise)

## Security Considerations

LaminarDB is an embedded database. Security considerations depend on your deployment model:

- **Embedded (library)**: Security is inherited from the host application. LaminarDB does not open network ports unless you use the admin API or server binary.
- **Server binary**: The standalone server exposes two listeners.
  - The Postgres-wire listener (`pgwire_bind`) supports MD5 password auth (plaintext or `pg_authid`-style pre-hashed), TLS with `pgwire_tls_min_version` pinning, optional mTLS via `pgwire_tls_client_ca`, and hot certificate reload. Trust auth is restricted to loopback binds; remote binds require `pgwire_allow_remote = true` plus configured users.
  - The HTTP admin API requires `server.console_token` on non-loopback binds. Protected routes use bearer authentication; the query-token alternative is limited to WebSocket upgrades. HTTP TLS terminates at a trusted reverse proxy. Restrict access to public health and metrics endpoints. The console token covers one administrative trust domain, without tenant- or object-level authorisation.
- **Connectors**: Kafka, PostgreSQL, and MongoDB connectors handle credentials. Connector configurations support TLS and are subject to secret masking in logs.

## Unsafe Code

All `unsafe` blocks in LaminarDB are documented with `// SAFETY:` comments explaining the invariants. Unsafe code is concentrated in performance-critical paths (Ring 0) and FFI boundaries.

We run `cargo +nightly miri test` in CI to detect undefined behaviour in unsafe code.
