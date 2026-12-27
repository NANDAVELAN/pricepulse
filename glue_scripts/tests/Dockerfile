# Runs the Glue tests without installing Java or PySpark on your computer (see "Tests" in README.md)
FROM spark:4.1.1-scala2.13-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir pytest==9.2.0
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip PYTHONDONTWRITEBYTECODE=1
USER spark
WORKDIR /repo/glue_scripts/tests
CMD ["python3", "-m", "pytest", "-q", "-p", "no:cacheprovider"]
