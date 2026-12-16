FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    --extra-index-url https://download.pytorch.org/whl/cpu \
    torch==2.6.0+cpu \
    transformers==4.49.0 \
    sentencepiece==0.2.0 \
    fastapi==0.115.12 \
    uvicorn==0.34.0

COPY app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
