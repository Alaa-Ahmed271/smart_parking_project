FROM apache/spark:4.0.2-python3
USER root
RUN pip3 install --no-cache-dir --break-system-packages pymongo \
    || pip3 install --no-cache-dir pymongo
