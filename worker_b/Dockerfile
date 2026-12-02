FROM python:3.9-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY ml.proto .

RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. ml.proto

CMD ["python", "main.py"]
