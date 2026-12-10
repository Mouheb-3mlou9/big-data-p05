FROM eclipse-temurin:8-jdk-jammy

ARG HADOOP_VERSION=3.3.6

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates procps grep sed \
 && rm -rf /var/lib/apt/lists/*

# L'archive est téléchargée une seule fois sur l'hôte par scripts/fetch_hadoop.sh
# (le réseau peut couper un téléchargement de 350 Mo lancé depuis un build Docker).
COPY hadoop-3.3.6.tar.gz /tmp/hadoop.tgz
RUN tar -xzf /tmp/hadoop.tgz -C /opt \
 && ln -s "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop \
 && rm /tmp/hadoop.tgz

ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV HADOOP_HEAPSIZE=512
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH=$PATH:/opt/hadoop/bin:/opt/hadoop/sbin

COPY conf/ /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh && mkdir -p /p05

# 9000 RPC NameNode | 9870 NameNode UI | 8088 YARN UI | 19888 History UI | 9864 DataNode UI | 10020 JobHistory RPC
EXPOSE 9000 9870 8088 19888 9864 10020

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
