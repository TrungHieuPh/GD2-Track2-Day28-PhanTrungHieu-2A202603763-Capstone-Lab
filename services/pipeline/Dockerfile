FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.12 \
    uvicorn==0.34.0 \
    duckdb==1.2.1 \
    deltalake==0.25.5 \
    pyarrow==19.0.1 \
    kafka-python-ng==2.2.3 \
    boto3==1.37.24 \
    psycopg[binary]==3.2.6 \
    httpx==0.28.1 \
    pyyaml==6.0.2 \
    prometheus-client==0.21.1

COPY app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
