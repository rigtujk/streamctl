# streamctl

A command-line tool for managing and monitoring data streams across multiple protocols.

## Features

- Multi-protocol support (Kafka, RabbitMQ, Redis Streams, NATS)
- Real-time stream monitoring and metrics
- Stream transformation and filtering
- Dead letter queue management
- Consumer group coordination
- Schema validation and evolution
- Backpressure handling

## Installation

```bash
pip install streamctl
```

## Usage

```bash
# Monitor a Kafka topic
streamctl monitor kafka://localhost:9092/my-topic

# Transform and forward streams
streamctl transform --input kafka://source --output redis://dest --filter "status=active"

# Manage consumer groups
streamctl groups list kafka://localhost:9092
```

## License

ISC
