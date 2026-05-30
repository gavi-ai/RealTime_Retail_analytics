FROM bitnami/spark:3.5.0

USER root

# Install Python package manager
RUN apt-get update && apt-get install -y python3-pip

# Copy over requirements and install them
COPY requirements.txt /opt/bitnami/spark/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/bitnami/spark/requirements.txt

# Revert to spark user for security
USER 1001