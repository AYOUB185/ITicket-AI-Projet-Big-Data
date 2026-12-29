FROM python:3.11-slim
RUN pip install --no-cache-dir prometheus-client==0.21.0 requests==2.32.3 psycopg2-binary==2.9.10
COPY monitoring/iticket_exporter.py /app/iticket_exporter.py
EXPOSE 9108
CMD ["python", "/app/iticket_exporter.py"]
