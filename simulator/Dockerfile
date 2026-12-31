# Máy ở cửa hàng: chỉ có Python và thư viện gửi Kafka, không có Spark
FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
WORKDIR /app
ENTRYPOINT ["python", "main.py"]
