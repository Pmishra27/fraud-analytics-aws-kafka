# serving/neo4j-sink/Dockerfile
FROM python:3.11-slim

# -----------------------------
# Install dependencies
# -----------------------------
RUN apt-get update && apt-get install -y \
    gcc g++ make librdkafka-dev libpq-dev curl gnupg \
    && rm -rf /var/lib/apt/lists/*

# Install Neo4j cypher-shell (official)
RUN curl -fsSL https://debian.neo4j.com/neotechnology.gpg.key | gpg --dearmor -o /usr/share/keyrings/neo4j.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/neo4j.gpg] https://debian.neo4j.com stable latest" > /etc/apt/sources.list.d/neo4j.list \
    && apt-get update && apt-get install -y cypher-shell \
    && rm -rf /var/lib/apt/lists/*

# -----------------------------
# Set working directory
# -----------------------------
WORKDIR /app

# -----------------------------
# Copy source files (use hyphen name)
# -----------------------------
COPY serving/neo4j-sink/neo4j-sink.py ./neo4j-sink.py
COPY serving/neo4j-sink/requirements.txt ./requirements.txt

# -----------------------------
# Install Python dependencies
# -----------------------------
RUN pip install --no-cache-dir -r requirements.txt

# -----------------------------
# Default command
# -----------------------------
CMD ["python", "-u", "neo4j-sink.py"]
