FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY services/mcp-data/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY services/mcp-data/app.py /app/app.py

EXPOSE 28112

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "28112"]
