FROM python:3.12-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir fastapi "uvicorn[standard]" httpx websockets python-multipart pillow

# Copy application files into the container image
COPY . /app

EXPOSE 8097
CMD ["uvicorn", "shim:app", "--host", "0.0.0.0", "--port", "8097", "--timeout-graceful-shutdown", "2"]
