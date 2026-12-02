FROM apache/spark:3.5.3-python3

USER root

RUN pip install --no-cache-dir \
    requests==2.32.3 \
    beautifulsoup4==4.12.3 \
    lxml==5.3.0

WORKDIR /workspace
