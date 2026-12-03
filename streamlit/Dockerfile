FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir streamlit==1.41.1 psycopg2-binary==2.9.10 requests==2.32.3 \
    plotly==5.24.1 pandas==2.2.3
COPY app.py /app/app.py
COPY config.toml /app/.streamlit/config.toml

EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address", "0.0.0.0", "--server.port", "8501", "--server.headless=true", "--browser.gatherUsageStats=false"]
