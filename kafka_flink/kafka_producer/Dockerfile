FROM python:3.11-slim

WORKDIR /app
COPY kafka_producer.py .

RUN pip install confluent-kafka

CMD ["python", "kafka_producer.py"]