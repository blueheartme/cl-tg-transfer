FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends aria2 qbittorrent-nox ffmpeg ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bot.py .
ENV PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python","bot.py"]
