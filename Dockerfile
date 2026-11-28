# One image for every Dabba role; select with ROLE=gen|fleetstate|dispatcher|slaguard|alertrouter|echo|bridge
FROM python:3.11-slim

WORKDIR /app

# kafka-python (pure Python, Apache-2.0) is vendored in ./vendor because the
# Condense build environment cannot reliably reach PyPI. No pip step needed.
COPY . .

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/vendor
EXPOSE 8080

CMD ["python", "-m", "apps.main"]
