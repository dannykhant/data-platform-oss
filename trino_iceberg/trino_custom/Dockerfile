FROM trinodb/trino:479

USER root

# Install the JMX Prometheus Java agent
RUN mkdir -p /opt/java_metrics && \
    curl -fL \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar \
    -o /opt/java_metrics/jmx_prometheus_javaagent-1.0.1.jar

COPY prometheus_config.yaml /opt/java_metrics/config.yaml
RUN chown -R trino:trino /opt/java_metrics

USER trino:trino