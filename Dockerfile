FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY libs libs
COPY services services
COPY tools tools
COPY load load
COPY db db
COPY config config
COPY bin bin
USER 10001
ENTRYPOINT ["/app/bin/run"]
