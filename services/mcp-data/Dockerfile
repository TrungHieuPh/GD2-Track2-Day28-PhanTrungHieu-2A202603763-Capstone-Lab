FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.12 \
    uvicorn==0.34.0 \
    PyJWT==2.10.1 \
    psycopg[binary]==3.2.6 \
    httpx==0.28.1 \
    prometheus-client==0.21.1

COPY shared/auth.py /app/auth.py
COPY shared/mcp_server.py /app/mcp_server.py
COPY mcp-data/app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
