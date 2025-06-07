# Base image with Python 3.10+ (adjust as needed)
FROM python:3.10-slim

# Install Java 11 and other dependencies
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk wget curl unzip git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set Java 11 as default
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Install Spark manually
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3
RUN curl -O https://downloads.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz && \
    tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz -C /opt && \
    ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark && \
    rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

# Set Spark environment variables
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

# Optional: Copy Iceberg Spark runtime JAR
ENV ICEBERG_VERSION=1.5.0
ENV ICEBERG_JAR_NAME=iceberg-spark-runtime-3.4_2.12-${ICEBERG_VERSION}.jar
RUN mkdir -p /home/jars && \
    curl -L -o /home/jars/${ICEBERG_JAR_NAME} https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.4_2.12/${ICEBERG_VERSION}/${ICEBERG_JAR_NAME}

# Set default working directory
WORKDIR /workspace

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Make the JARs directory available to Spark via PYSPARK_SUBMIT_ARGS
ENV PYSPARK_SUBMIT_ARGS="--jars /home/jars/${ICEBERG_JAR_NAME} pyspark-shell"

# Expose Jupyter (if needed)
EXPOSE 8888

# Start Jupyter (optional)
CMD ["jupyter", "notebook", "--ip=0.0.0.0", "--port=8888", "--allow-root", "--NotebookApp.token=''", "--NotebookApp.password=''"]
