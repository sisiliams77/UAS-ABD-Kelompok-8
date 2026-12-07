FROM spark:3.5.9-python3
USER root
RUN apt-get update && apt-get install -y python3-numpy && rm -rf /var/lib/apt/lists/*
USER spark
