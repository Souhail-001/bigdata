FROM eclipse-temurin:11-jre-jammy AS java
FROM python:3.11-slim-bookworm AS base
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk TZ=UTC PYTHONUNBUFFERED=1 PATH=/opt/java/openjdk/bin:$PATH
RUN apt-get update && apt-get install -y --no-install-recommends bash curl procps gzip tar hostname ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /project

FROM base AS hadoop
ENV HADOOP_HOME=/opt/hadoop HIVE_HOME=/opt/hive HADOOP_CONF_DIR=/etc/souk HIVE_CONF_DIR=/etc/souk \
    HADOOP_HEAPSIZE_MAX=512 HADOOP_OPTS=-XX:ActiveProcessorCount=3 PATH=/opt/hadoop/bin:/opt/hive/bin:$PATH
SHELL ["/bin/bash","-o","pipefail","-c"]
RUN mkdir /opt/hadoop && curl -fsSL --retry 3 https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz -o /tmp/hadoop.tgz && \
    tar xzf /tmp/hadoop.tgz --strip-components=1 -C /opt/hadoop && rm /tmp/hadoop.tgz
COPY infra/*.xml /etc/souk/
COPY infra/start.sh /start.sh
ENTRYPOINT ["bash","/start.sh"]

FROM hadoop AS hive
RUN mkdir /opt/hive && curl -fsSL --retry 3 https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz -o /tmp/hive.tgz && \
    tar xzf /tmp/hive.tgz --strip-components=1 -C /opt/hive && rm /tmp/hive.tgz && \
    rm /opt/hive/lib/guava-*.jar /opt/hive/lib/postgresql-9*.jar && cp /opt/hadoop/share/hadoop/common/lib/guava-*.jar /opt/hive/lib/ && \
    curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar -o /opt/hive/lib/postgresql.jar

FROM base AS app
COPY requirements.txt infra/jars.txt ./
RUN pip install --no-cache-dir --retries 5 --timeout 120 -r requirements.txt && mkdir /opt/jars && \
    while read -r path; do curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/$path.jar" -o "/opt/jars/${path##*/}.jar" || exit 1; done < jars.txt
COPY app/ app/
COPY tests/ tests/
COPY infra/job.sh /job.sh
