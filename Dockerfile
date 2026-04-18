FROM nedbank-de-challenge/base:1.0

# Install any additional Python dependencies you need beyond the base image.
# Leave requirements.txt empty if the base packages are sufficient.
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN apt-get update && apt-get install -y procps

RUN mkdir -p /opt/spark/jars/offline

# Download Delta Spark and Delta Storage JARs (v3.1.0)
# Note: These URLs point directly to the Maven Central binary files
RUN curl -o /opt/spark/jars/offline/delta-spark_2.12-3.1.0.jar \
    https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar && \
    curl -o /opt/spark/jars/offline/delta-storage-3.1.0.jar \
    https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH=$SPARK_HOME/bin:$PATH
ENV SPARK_LOCAL_IP=127.0.0.1
ENV SPARK_LOCAL_HOSTNAME=localhost
ENV HOSTNAME=localhost
ENV SPARK_SUBMIT_OPTS="-Dspark.driver.host=127.0.0.1"
ENV LOGNAME=localhost
ENV SPARK_DRIVER_HOST=127.0.0.1
ENV SPARK_DRIVER_BIND_ADDRESS=127.0.0.1
ENV _JAVA_OPTIONS="-Djava.net.preferIPv4Stack=true -Djava.net.preferIPv4Addresses=true"
ENV PYSPARK_SUBMIT_ARGS="--jars /opt/spark/jars/offline/delta-spark_2.12-3.1.0.jar,/opt/spark/jars/offline/delta-storage-3.1.0.jar \
    --conf spark.driver.host=127.0.0.1 \
    --conf spark.driver.bindAddress=127.0.0.1 \
    pyspark-shell"
	
# Copy pipeline code and configuration into the image.
# Do NOT copy data files or output directories — these are injected at runtime
# via Docker volume mounts by the scoring system.
COPY pipeline/ pipeline/
COPY config/ config/

# Entry point — must run the complete pipeline end-to-end without interactive input.
# The scoring system uses this CMD directly; do not require TTY or stdin.
CMD ["python", "-m", "pipeline.run_all"]
