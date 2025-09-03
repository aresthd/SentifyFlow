# Base image Pytorch
# FROM python:3.9.7-slim
FROM pytorch/pytorch:2.7.1-cuda11.8-cudnn9-runtime


# Install system dependencies (kalau perlu)
RUN apt-get update && apt-get install -y \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy project files
COPY ./script /app/script
COPY ./config /app/config
# COPY ./.env /app/.env
COPY ./requirements.txt /requirements.txt
# COPY ./data/data_predict.csv /app/data/data_predict.csv
# COPY ./model/model_state_dict.pth /app/model/model_state_dict.pth
COPY ./model/sentiment-classifier-fine-tuned /app/model/sentiment-classifier-fine-tuned
COPY ./Dockerfile /app/Dockerfile
COPY ./docker-compose.yaml /app/docker-compose.yaml

# Install Python dependencies
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r /requirements.txt

# Set workdir
WORKDIR /app

# # Buat folder data output
RUN mkdir -p /app/data

# Default command (bisa override di docker-compose)
CMD ["python", "script/predict.py"]
