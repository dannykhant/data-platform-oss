# Use Flink 1.20, as Flink 2.0 doesn't have a compatible Iceberg version yet.  
FROM flink:1.20

RUN apt-get update -y && \
    apt-get install -y \
    openjdk-17-jdk \
    python3 \
    python3-pip \
    python3-dev \
    g++ \
    curl && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV PATH=$JAVA_HOME/bin:$PATH

RUN cd /opt/flink/lib/ && \  
    curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.1/iceberg-flink-runtime-1.20-1.9.1.jar && \  
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar && \ 
    curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-nessie/1.9.1/iceberg-nessie-1.9.1.jar && \ 
    curl -LO https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.31.9/bundle-2.31.9.jar
    
# add Kafka connector  
RUN cd /opt/flink/lib/ && \  
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar && \
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/3.4.0-1.20/flink-connector-kafka-3.4.0-1.20.jar && \
    curl -LO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar

# install PyFlink
ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3
ENV PYFLINK_PYTHON=/usr/bin/python3
ENV FLINK_HOME=/opt/flink
RUN pip3 install --no-cache-dir apache-flink==1.20

# add python script
USER flink
RUN mkdir -p /opt/flink/usrlib
ADD --chown=flink:flink flink_job.py /opt/flink/usrlib/flink_job.py