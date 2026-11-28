# One image for every Dabba role; select with ROLE=gen|fleetstate|dispatcher|slaguard|echo|bridge
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
# Condense builders can have slow PyPI access: generous timeout + retries.
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt

COPY . .

ENV PYTHONUNBUFFERED=1
EXPOSE 8080

CMD ["python", "-m", "apps.main"]
