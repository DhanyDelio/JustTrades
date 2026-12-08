FROM python:3.11-slim

# Set timezone to Asia/Jakarta and writable Matplotlib cache dir (binary wheel runtime only)
ENV TZ=Asia/Jakarta \
    MPLCONFIGDIR=/tmp/matplotlib

RUN apt-get update && apt-get install -y --no-install-recommends tzdata ca-certificates && \
    ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone && \
    mkdir -p /tmp/matplotlib && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install only verified bot runtime dependencies (excludes dashboard packages) using binary wheels
COPY requirements-bot.txt .
RUN pip install --no-cache-dir --prefer-binary -r requirements-bot.txt

# Copy runtime application source (filtered by .dockerignore)
COPY . .

# Entry point (fail-closed trading-disabled by default)
CMD ["python", "live_bot.py"]
