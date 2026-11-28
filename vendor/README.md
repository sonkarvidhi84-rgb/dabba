# Vendored dependencies

`kafka/` and `kafka_python-3.0.13.dist-info/` are an unmodified copy of
[kafka-python](https://github.com/dpkp/kafka-python) 3.0.13 (Apache License 2.0;
license and metadata in the dist-info folder), unpacked from the official PyPI wheel.

They are vendored only so the Condense build (which cannot reliably reach PyPI)
needs no network: the Dockerfile sets `PYTHONPATH=/app/vendor`.
Locally, install normally with `pip install -r requirements.txt`.
