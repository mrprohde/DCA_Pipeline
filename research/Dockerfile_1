# Use a lightweight, stable base image for ARM architecture (Raspberry Pi).
FROM python:3.11-slim-bookworm

# --- Metadata and Environment ---
LABEL maintainer="Devon"
LABEL description="DCA Hub Server running FastAPI and YOLOv8."

ENV APP_HOME=/app
WORKDIR $APP_HOME
ENV PYTHONUNBUFFERED=1
ENV LOG_LEVEL=info

# --- System Dependencies ---
# Install system packages required for psycopg2 (libpq-dev) and OpenCV (libgl1-mesa-glx).
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libgl1-mesa-glx \
        libpq-dev \
        libglib2.0-0 \
        build-essential \
        libcap-dev \
    && rm -rf /var/lib/apt/lists/*

# --- Application Dependencies ---
# Copy requirements.txt and install ALL Python dependencies from it.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# --- Application Files ---
# Copy the rest of the application source code.
COPY . $APP_HOME

# --- Volume and Directory Setup ---
RUN mkdir -p /app/event_captures \
    && mkdir -p /app/db_data

# --- Container Startup ---
# Define the command to run when the container starts. (This is for the API only, 
# the worker overrides this in docker-compose.yml)
CMD uvicorn api:app --host 0.0.0.0 --port 8000 --log-level $LOG_LEVEL
