
FROM ubuntu:20.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        wget \
        openjdk-11-jdk \
        python3 \
        python3-pip \
        python3-dev \
        && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# 复制已下载的 Spark 安装包到镜像内
COPY spark-3.3.0-bin-hadoop3.tgz /opt/

# 解压并配置 Spark
RUN cd /opt && \
    tar -xzf spark-3.3.0-bin-hadoop3.tgz && \
    mv spark-3.3.0-bin-hadoop3 /opt/spark && \
    rm spark-3.3.0-bin-hadoop3.tgz

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# 安装 PySpark
RUN pip3 install --no-cache-dir pyspark==3.3.0

WORKDIR /opt/spark/work-dir
COPY wordcount.py .


CMD ["/bin/bash"]
