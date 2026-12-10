FROM apache/spark:4.2.0-python3

USER root
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-cache Spark 4.2.0 Kafka connector JARs during build so runtime startup is instant
RUN printf 'from pyspark.sql import SparkSession\ns = SparkSession.builder.master("local[1]").getOrCreate()\ns.stop()\n' > /tmp/cache_jars.py \
    && /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /tmp/cache_jars.py \
    && rm -f /tmp/cache_jars.py

COPY stream_processor.py .

ENV PYTHONUNBUFFERED=1
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "2g", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0", "/app/stream_processor.py"]
