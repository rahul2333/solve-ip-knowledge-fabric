FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY data ./data
RUN pip install --no-cache-dir .
EXPOSE 8080
CMD ["python", "-m", "solve_ip_fabric", "--db", "/app/data/catalog.sqlite", "serve", "--host", "0.0.0.0", "--port", "8080"]
