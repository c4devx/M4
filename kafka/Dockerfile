FROM jupyter/pyspark-notebook:spark-3.5.0

USER root

# Copy and install only consumer requirements at build time to speed up container start
COPY consumer-requirements.txt /tmp/consumer-requirements.txt
RUN pip install --no-cache-dir -r /tmp/consumer-requirements.txt

ENV PATH="/opt/spark/bin:${PATH}"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH}"

WORKDIR /app
COPY . /app/
