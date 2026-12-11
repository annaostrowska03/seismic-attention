# Airflow for the replay of a simulated week (docs/replay.md), started only with `--profile replay`.
# The same image runs the tests: service spark-tests, scripts/run_spark_tests.py.
#
# Built on the Spark image: DAG tasks call spark-submit directly (client mode, master
# spark://spark-master:7077) and the replay's streaming driver runs in this container, so Airflow
# needs no access to the Docker daemon. Python 3.8 here = Python 3.8 on the Spark workers.
FROM apache/spark:3.5.3-python3

USER root

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.8

# Airflow 2.10 is the last line that supports Python 3.8; the official constraints pin every
# dependency. confluent-kafka (pinned there too) is used to reset the replay topic.
# The image's pip 20 does not know manylinux_2_28 wheels and would compile from source: upgrade it first.
RUN python3 -m pip install --no-cache-dir --upgrade "pip<25.1" \
 && python3 -m pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" confluent-kafka \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Libraries of the replay's models (numpy, river, lightgbm, scikit-learn) and the Cassandra client, pinned for
# Python 3.8 (see the file). Only the driver runs Python model code: the Spark workers have no numpy, so the
# models must not run Python on the executors (docs/replay.md, section 4).
COPY requirements.txt /tmp/requirements-models.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-models.txt \
 && python3 -m pip check

ENV AIRFLOW_HOME=/opt/airflow \
    PATH=/opt/spark/bin:${PATH}

WORKDIR /opt/airflow
