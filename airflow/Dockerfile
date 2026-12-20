
FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "dbt-core==1.8.5" \
    "dbt-postgres==1.8.2"

COPY src/lakehouse /opt/airflow/src/lakehouse

ENV PYTHONPATH="/opt/airflow/src:${PYTHONPATH}"

RUN pip check