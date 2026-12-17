# Eclog Real-Time Data Engineering Pipeline

A real-time log analytics pipeline using Hadoop, Flume, Kafka, and Spark.

## Architecture

Logs -> Flume -> Kafka -> Spark -> HDFS

## Project Structure

- hdfs/: Hadoop Docker Compose configuration
- pipeline/: Replay script, Flume agents, and Spark streaming job
- flume-image/: Flume Docker image
- flume-hdfs-image/: Flume HDFS Docker image
- docs/: Project documentation and architecture

## Technologies

- Apache Hadoop
- Apache Flume
- Apache Kafka
- Apache Spark
- Docker

