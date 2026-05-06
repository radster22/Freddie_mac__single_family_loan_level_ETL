FROM python:3.12-slim-bookworm

# Install Java 11 and process management tools
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk-headless procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Keep container running for VS Code access
CMD ["tail", "-f", "/dev/null"]