FROM apache/spark:3.5.7-scala2.12-java17-python3-r-ubuntu

USER root

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PATH="/opt/spark/bin:${PATH}"

WORKDIR /app
COPY . /app/