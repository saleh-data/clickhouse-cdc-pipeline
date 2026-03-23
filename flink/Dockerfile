############################################
#       Build Clickhouse connector         #
############################################
FROM maven:3.8.5-openjdk-11 AS builder

# Clone or copy the source code into /app
WORKDIR /app
RUN git clone --branch release-1.16 https://github.com/itinycheng/flink-connector-clickhouse.git .

# Build the project and produce the uber-jar (adjust commands as needed)
RUN mvn clean package -DskipTests


#############################
#       Final Stage         #
#############################
FROM flink:1.16

# install clickhouse connector
COPY --from=builder /app/target/*.jar /opt/flink/lib/

# install python3
RUN apt-get update -y && \
apt-get install -y build-essential libssl-dev zlib1g-dev libbz2-dev libffi-dev maven && \
wget https://www.python.org/ftp/python/3.7.9/Python-3.7.9.tgz && \
tar -xvf Python-3.7.9.tgz && \
cd Python-3.7.9 && \
./configure --without-tests --enable-shared && \
make -j6 && \
make install && \
ldconfig /usr/local/lib && \
cd .. && rm -f Python-3.7.9.tgz && rm -rf Python-3.7.9 && \
ln -s /usr/local/bin/python3 /usr/local/bin/python && \
apt-get clean && \
rm -rf /var/lib/apt/lists/*

# install PyFlink
RUN pip3 install apache-flink==1.16

# install Kafka connectors
RUN wget -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.16.0/flink-sql-connector-kafka-1.16.0.jar  && \
wget -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.16.0/flink-sql-avro-confluent-registry-1.16.0.jar &&\
wget -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro/1.16.0/flink-sql-avro-1.16.0.jar



