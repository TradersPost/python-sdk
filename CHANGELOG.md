# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-21 (API description f3728c1a3cb5)

**Fixed**

- The Python SDK closes its TLS connection when a stream closes: A stream over TLS no longer leaves an unclosed transport behind when the server closes the connection first, which Python 3.10 reported as a ResourceWarning.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

