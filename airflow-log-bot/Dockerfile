FROM python:3.13-slim

WORKDIR /app

# Install dependencies first (cached layer)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY config.py airflow_client.py analysis.py bot.py server.py check.py ./
COPY static/ ./static/

# Logs folder is mounted read-only at runtime (see docker-compose.yml)
# The bot never writes to it.

EXPOSE 8501

# Run the check then start the FastAPI server
CMD ["sh", "-c", "python check.py && uvicorn server:app --host 0.0.0.0 --port 8501"]
