FROM apache/airflow:2.9.1-python3.11

# Switch to root to install system packages
USER root

# Install system dependencies
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         vim \
         curl \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Copy requirements and install Python packages
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copy entrypoint script
COPY scripts/entrypoint.sh /opt/airflow/scripts/entrypoint.sh

# Set proper permissions
USER root
RUN chmod +x /opt/airflow/scripts/entrypoint.sh
USER airflow
