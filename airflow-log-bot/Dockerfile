FROM python:3.13-slim

WORKDIR /app

# Install dependencies first (cached layer)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY config.py airflow_client.py analysis.py bot.py app.py check.py ./

# Logs folder is mounted read-only at runtime (see docker-compose.yml)
# The bot never writes to it.

EXPOSE 8501

# Run the check then start Streamlit
CMD ["sh", "-c", "python check.py && streamlit run app.py --server.headless true --server.address 0.0.0.0"]
