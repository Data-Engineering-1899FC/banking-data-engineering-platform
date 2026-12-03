FROM python:3.12-slim

WORKDIR /app
COPY requirements-consumer.txt .
RUN pip install --no-cache-dir -r requirements-consumer.txt

COPY common.py consumer.py live_producer.py ./

ENV PYTHONUNBUFFERED=1
CMD ["python", "consumer.py"]
