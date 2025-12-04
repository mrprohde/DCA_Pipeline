# Use a lightweight, stable base image for ARM architecture (Raspberry Pi).
# python:3.11-slim-bookworm is an excellent choice for balancing size and stability.
FROM python:3.11-slim-bookworm

# --- Metadata ---
LABEL maintainer="Devon"
LABEL description="DCA Hub Server running FastAPI and YOLOv8 Watchdog."

# --- Environment Variables ---
# Set the application root directory inside the container
ENV APP_HOME=/app
WORKDIR $APP_HOME

# --- Debugging and Logging Configuration ---
# Set PYTHONUNBUFFERED to 1 to ensure Python stdout and stderr streams are not buffered.
# This is CRITICAL for seeing real-time logs in 'docker logs -f dca_hub_server'.
ENV PYTHONUNBUFFERED=1

# Set log level for Uvicorn (FastAPI server). Default is info.
# Change to 'debug' for more verbose output on HTTP requests.
ENV LOG_LEVEL=info

# --- System Dependencies ---
# Update apt and install system packages required for Python packages.
# 'libgl1-mesa-glx' is required for OpenCV (cv2) on slim/headless environments.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libgl1-mesa-glx \
        libpq-dev \
        libglib2.0-0 \
        build-essential \
        libcap-dev \
    && rm -rf /var/lib/apt/lists/*

# --- Application Dependencies ---
# Copy only the requirements file first to take advantage of Docker's layer caching.
COPY requirements.txt .

# Install Python dependencies. We include all necessary libraries here.
# 'opencv-python' is added to provide the robust cv2.imread() function.
RUN pip install --no-cache-dir -r requirements.txt \
    "uvicorn[standard]" \
    fastapi \
    requests \
    watchdog \
    python-dotenv \
    opencv-python \
    numpy \
    ultralytics

# --- Application Files ---
# Copy the rest of the application source code.
COPY . $APP_HOME

# --- Volume and Directory Setup ---
# Create the necessary directories for file persistence and Watchdog monitoring.
# These match the volumes mounted in the 'docker run' command.
RUN mkdir -p /app/event_captures \
    && mkdir -p /app/db_data

# --- Container Startup ---
# Define the command to run when the container starts.
# We use the LOG_LEVEL variable set above.
CMD uvicorn main:app --host 0.0.0.0 --port 8000 --log-level $LOG_LEVEL

