# Vendored dependencies

Everything in this folder is an unmodified copy of an official PyPI wheel,
unpacked as-is. Licenses and metadata are in each `*.dist-info` folder.

| Package | Version | License | Used by |
|---|---|---|---|
| kafka-python | 3.0.13 | Apache-2.0 | every role (Kafka bus) |
| aiohttp | 3.14.5 | Apache-2.0 / MIT | bridge (dashboard server) |
| aiohappyeyeballs, aiosignal, async-timeout, attrs, frozenlist, idna, multidict, propcache, typing-extensions, yarl | see dist-info | Apache-2.0 / MIT / BSD / PSF | aiohttp dependencies |

The aiohttp wheels are the CPython 3.11 manylinux x86_64 builds, matching the
`python:3.11-slim` base image.

They are vendored only so the Condense build (which cannot reliably reach PyPI)
needs no network: the Dockerfile sets `PYTHONPATH=/app/vendor`.
Locally, install normally with `pip install -r requirements-bridge.txt`; the
vendor folder is not on your path unless you add it.
