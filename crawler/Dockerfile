# Base image Python 3.9.7
FROM python:3.9.7-slim

# # Base image node 22.13.1
# FROM node:22.13.1-slim

# Install Chrome & dependencies
RUN apt-get update && apt-get install -y \
    wget \
    gnupg \
    curl \
    unzip \
    fonts-liberation \
    libappindicator3-1 \
    libasound2 \
    libatk-bridge2.0-0 \
    libatk1.0-0 \
    libcups2 \
    libdbus-1-3 \
    libgdk-pixbuf2.0-0 \
    libnspr4 \
    libnss3 \
    libx11-xcb1 \
    libxcomposite1 \
    libxdamage1 \
    libxrandr2 \
    xdg-utils \
    libu2f-udev \
    ca-certificates \
    --no-install-recommends && \
    rm -rf /var/lib/apt/lists/*

# Install Google Chrome Stable
RUN curl -fsSL https://dl.google.com/linux/linux_signing_key.pub | gpg --dearmor -o /etc/apt/trusted.gpg.d/google.gpg && \
    echo "deb [arch=amd64] http://dl.google.com/linux/chrome/deb/ stable main" > /etc/apt/sources.list.d/google-chrome.list && \
    apt-get update && apt-get install -y google-chrome-stable && \
    rm -rf /var/lib/apt/lists/*

# Optional: Set environment var (beberapa tools cari di sini)
ENV CHROME_BIN="/usr/bin/google-chrome"



# Install Node.js 22.13.1 + npm 10.9.2
# RUN apt-get update && apt-get install -y curl \
#     && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
#     && apt-get install -y nodejs \
#     && npm install -g npm@10.9.2 \
#     && node --version && npm --version \
#     && apt-get clean && rm -rf /var/lib/apt/lists/*

# Work for crawling_data.py
RUN apt-get update && apt-get install -y curl gnupg && \
    curl -fsSL https://deb.nodesource.com/setup_22.x | bash - && \
    apt-get install -y nodejs && \
    npm install -g tweet-harvest && \
    npx playwright install --with-deps chromium && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# RUN apt-get update && apt-get install -y \
#     curl gnupg \
#     libglib2.0-0 libnspr4 libnss3 libdbus-1-3 \
#     libatk1.0-0 libatk-bridge2.0-0 libatspi2.0-0 \
#     libx11-6 libxcomposite1 libxdamage1 libxext6 \
#     libxfixes3 libxrandr2 libgbm1 libxcb1 libxkbcommon0 libasound2 \
#     && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
#     && apt-get install -y nodejs \
#     && npm install -g npm@10.9.2 tweet-harvest \
#     && npx playwright install-deps \
#     && npx playwright install \
#     && apt-get clean && rm -rf /var/lib/apt/lists/*


# Copy project files
COPY ./script /app/script
COPY ./config /app/config
COPY ./.env /app/.env
COPY ./requirements.txt /requirements.txt
# COPY ./script/crawling_data.py /app/crawling_data.py
# COPY ./script/get_token.py /app/get_token.py
COPY ./Dockerfile /app/Dockerfile
COPY ./docker-compose.yaml /app/docker-compose.yaml

# Install Python dependencies
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r /requirements.txt

# Set workdir
WORKDIR /app

# Buat folder data output
RUN mkdir -p /app/script/tweets-data /app/data

# Default command (bisa override di docker-compose)
CMD ["python", "script/crawling_data.py"]
