FROM apache/spark:3.5.1-python3
USER root
RUN pip3 install --no-cache-dir jupyterlab pyspark==3.5.1 delta-spark==3.2.0 \
    graphframes==0.6 numpy pandas matplotlib networkx
WORKDIR /work
