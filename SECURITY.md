# Security Policy

`bloodstack-queue` (`bloodstack_queue`) — Persistent job queue in pure Blood with lease deadlines and fencing tokens, exponential-backoff retry, dead-lettering, delayed jobs, an append-only WAL, and AMQP/Kafka wire codecs with blocking clients.

This package follows the
[Bloodstack umbrella security policy](https://github.com/0xLulzSec/bloodstack/blob/main/SECURITY.md).
Where this file is stricter, this file wins for this package.

Blood is early pre-alpha, and this package inherits that reality.
The broker clients support TLS 1.3 (X25519 only, mandatory
certificate authentication against caller-supplied trust anchors
and/or an SPKI pin, no insecure-skip-verify, no TLS 1.2 fallback,
no OCSP/CRL revocation checking, client-certificate signing with
Ed25519 only) and SASL PLAIN, AMQPLAIN, EXTERNAL and
SCRAM-SHA-256/512. PLAIN and AMQPLAIN expose the password to anyone
on the path, so the clients refuse them over plaintext to a
non-loopback host; plaintext to a loopback broker is still
plaintext. SCRAM channel binding (-PLUS) is not implemented and is
refused rather than downgraded. The TLS and SASL code is new,
written for this package, and **nothing here is audited or
certified**. Do not treat a green test or lint result from this
package as a security audit of your own code.

## Reporting a vulnerability

**Do not open a public issue for a security vulnerability.**

Report it privately. If this repository's GitHub private
vulnerability reporting form is enabled (Security tab → Report a
vulnerability), use it. Otherwise use the private contact below.

> Private security contact: **anonymous@rebirth666.com**.

A useful report includes:

- the package name and exact version, and the Blood toolchain version
  (`blood --version`);
- the affected component and the security property that fails;
- a minimal reproduction: code, configuration, and steps;
- the impact you observed, and the conditions needed to trigger it.

Please do not include real credentials, tokens, or private data from
third parties. Redact secrets and use synthetic values.

## Responsible disclosure

- Coordinated-disclosure window: **90 days** from the private report,
  or until a fix is released, whichever comes first. If a fix needs
  longer, maintainers will say so in the private thread and agree a
  new date with the reporter.
- Do not access, modify, or exfiltrate data that is not yours while
  testing. Test against your own installation and your own data.
- Do not run denial-of-service tests against infrastructure you do
  not own.
- Good-faith reporters are credited in the advisory and changelog,
  unless they ask not to be named.
- There is currently **no paid bug-bounty program**.

## What to expect from maintainers

Targets for an independently maintained project, not an SLA:

| Step | Target |
|---|---|
| Acknowledge a private report | within 7 days |
| Confirm or dispute the issue, with reasoning | within 14 days |
| Fix released, or a dated plan shared with the reporter | within 90 days |
| Public advisory with the fix | together with the fixed release |

## Supported versions

| Scope | Supported |
|---|---|
| This package | The **latest released version**, on the Blood toolchain version stated in its release notes. |
| Older releases | **Not supported.** Security fixes land in a new release; upgrade to the latest. |
| Unreleased branches and forks | Not supported. |
| Before the first tag | Only the current `main`; no version is labeled shipped. |
| Blood itself | Upstream — report toolchain vulnerabilities to the Blood project. |

## Declared surface

- Capabilities (`caps`): none in the manifest (`caps: []`) —
  functions declare `needs { std.sys.Fs }` for the WAL, and the
  broker clients declare `needs { std.sys.Net, std.sys.Dns,
  std.sys.Clock, std.sys.Random }` for connecting (TLS keys and
  SCRAM nonces) and Net/Clock afterwards, for the caller to grant;
  `test_caps: [.Fs, .Net, .Scheduler, .Clock, .Random]` is
  test-only
- FFI / native bridges: none
- Dependencies: none (`deps: []`)
- External services / data leaving the machine: only the AMQP or
  Kafka broker the caller names in the client config; the queue
  core itself owns no socket

A lease token is a **fencing token, not a credential**: tokens are
issued sequentially and are predictable by design, and anyone who
can read the WAL can read current tokens and every job payload in
it (including the `.quarantine` suffix preserved after corruption).
Never expose `ack`/`fail`/`extend_lease` (or
`requeue_dead`/`purge_dead`) to untrusted callers without an
authorization wrapper that binds each job to its owner, and protect
the WAL file like the data it contains. Broker credentials are the
caller's to supply and rotate; do not put real ones in job payloads.

Anything beyond this declared surface is a defect; report it as above.

## Scope

In scope: this package's code and its published release artifacts.
Out of scope: the Blood toolchain itself (report upstream),
third-party services this package merely connects to, and
vulnerabilities that require an attacker to already control the
machine, the deployment environment, or the application's own
secrets. When in doubt, report privately and let maintainers triage.
