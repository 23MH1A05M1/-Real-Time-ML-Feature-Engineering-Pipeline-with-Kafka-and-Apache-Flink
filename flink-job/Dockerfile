FROM flink:1.17.1-scala_2.12-java11

RUN apt-get update && \
    apt-get install -y python3 python3-pip curl && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install apache-flink==1.17.1 kafka-python==2.0.2

RUN curl -L -o /opt/flink/lib/flink-sql-connector-kafka-1.17.1.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.17.1/flink-sql-connector-kafka-1.17.1.jar

RUN mkdir -p /opt/flink/userjobs
COPY feature_job.py /opt/flink/userjobs/feature_job.py