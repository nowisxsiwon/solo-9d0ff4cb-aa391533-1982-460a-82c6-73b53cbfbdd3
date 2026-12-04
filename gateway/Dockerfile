FROM python:3.11-slim

WORKDIR /app
COPY app.py /app/app.py

# No third-party dependencies: the gateway only uses the Python standard
# library, so no pip install is needed.
EXPOSE 8000
ENTRYPOINT ["python", "-I", "/app/app.py", "--host", "0.0.0.0", "--port", "8000"]
