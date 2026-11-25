FROM bitnamilegacy/spark:3.5.0

USER root

COPY requirements.txt /tmp/spark-requirements.txt

RUN /opt/bitnami/python/bin/python3 -m pip install \
        --no-cache-dir \
        -r /tmp/spark-requirements.txt \
    && /opt/bitnami/python/bin/python3 -m pip check \
    && /opt/bitnami/python/bin/python3 -c \
        "import numpy, pandas, pyarrow, pyspark; \
         print('NumPy:', numpy.__version__); \
         print('Pandas:', pandas.__version__); \
         print('PyArrow:', pyarrow.__version__); \
         print('PySpark:', pyspark.__version__)"

ENV PYSPARK_PYTHON=/opt/bitnami/python/bin/python3
ENV PYARROW_IGNORE_TIMEZONE=1

USER 1001