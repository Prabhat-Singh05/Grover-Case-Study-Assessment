FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY generate.py .
USER 65534:65534
ENTRYPOINT ["python", "-u", "/app/generate.py"]
