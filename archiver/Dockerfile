# Stage 1 : Build
FROM python:3.11-slim AS builder
WORKDIR /app
COPY requirements.txt .
RUN pip install --user --no-cache-dir -r requirements.txt

# Stage 2 : Runtime
FROM python:3.11-slim
WORKDIR /app
COPY --from=builder /root/.local /root/.local
COPY archiver.py .
RUN mkdir -p /data
ENV PATH=/root/.local/bin:$PATH
ENV PYTHONUNBUFFERED=1
ENV CSV_FILE=/data/delivery_log.csv
ENV DB_FILE=/data/delivery.db
CMD ["python", "archiver.py"]