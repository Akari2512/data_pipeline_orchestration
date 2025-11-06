FROM apache/airflow:3.1.1 
ENV PYTHONPATH="/opt/airflow"
RUN pip install --no-cache-dir \ 
    apache-airflow \
    apache-airflow-providers-mysql \
    pandas \
    PyGithub \
    PyMySQL \
    sqlalchemy \ 
    requests
