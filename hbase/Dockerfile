FROM eclipse-temurin:11-jre

ENV HBASE_VERSION=2.6.4 \
    HBASE_HOME=/opt/hbase
ENV PATH="${HBASE_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends curl procps \
    && mkdir -p "${HBASE_HOME}" \
    && curl -fsSL "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz" \
    | tar -xz -C "${HBASE_HOME}" --strip-components=1 \
    && rm -rf /var/lib/apt/lists/*

COPY hbase-site.xml "${HBASE_HOME}/conf/hbase-site.xml"
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 8080 16010
ENTRYPOINT ["/entrypoint.sh"]