FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY services/research-agent/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY services/research-agent/app.py /app/app.py

EXPOSE 28111

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "28111"]
