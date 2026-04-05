FROM apache/airflow:2.9.1

USER root

RUN apt-get update && apt-get install -y openjdk-17-jdk procps && apt-get clean

USER airflow

RUN pip install pyspark==3.5.1 boto3 python-dotenv

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64