# syntax=docker/dockerfile:1
FROM python:3.11

WORKDIR /app

# Install Python dependencies first
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy application
COPY . .

# Default runtime env (can be overridden in docker-compose)
ENV FLASK_RUN_HOST=0.0.0.0 \
    FLASK_RUN_PORT=5000

# Expose the port the app runs on 
EXPOSE 5000

# Run the application (Socket.IO server)
CMD ["python", "app.py"]