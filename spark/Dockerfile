FROM apache/spark:4.1.0-scala2.13-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir "pandas<3" "pyarrow<22" cassandra-driver
