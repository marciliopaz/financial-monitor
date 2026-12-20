FROM prefecthq/prefect:3.7.6-python3.12
WORKDIR /opt/prefect
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY flows ./flows
COPY tasks ./tasks
COPY services ./services
COPY database ./database
COPY config ./config
COPY deploy.py .
ENV PYTHONPATH=/opt/prefect
