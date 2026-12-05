FROM metabase/metabase:v0.57.4 AS metabase
FROM eclipse-temurin:21-jre-jammy
ENV MB_JETTY_HOST=0.0.0.0 MB_PLUGINS_DIR=/plugins
WORKDIR /app
COPY --from=metabase /app/metabase.jar /app/metabase.jar
COPY --from=metabase /app/run_metabase.sh /app/run_metabase.sh
RUN mkdir -p /plugins /metabase-data
ENTRYPOINT ["/app/run_metabase.sh"]
