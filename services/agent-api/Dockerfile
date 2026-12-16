FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.12 \
    uvicorn==0.34.0 \
    PyJWT==2.10.1 \
    httpx==0.28.1 \
    prometheus-client==0.21.1 \
    psycopg[binary]==3.2.6 \
    psycopg-pool==3.2.6 \
    langchain-core==0.3.51 \
    langchain-openai==0.3.12 \
    langgraph==0.3.29 \
    langgraph-checkpoint-postgres==2.0.19

COPY shared/auth.py /app/auth.py
COPY agent-api/app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
