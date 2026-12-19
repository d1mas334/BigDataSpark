FROM apache/spark:3.5.5-python3
USER root
COPY requirements.txt /tmp/
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt
ADD https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar /opt/spark/jars/postgresql.jar
RUN chmod 644 /opt/spark/jars/postgresql.jar
USER 185
WORKDIR /app
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "--conf", "spark.ui.enabled=false"]
CMD ["/app/star.py"]
