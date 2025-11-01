# Go Kafka Example

### What this is?

Apache Kafka with GO - this is one of the best ways to use Kafka with GO - using Sarama by IBM. This library is very stable, provides a lot of functionality and can 100% be used in production (unlike other kafka libraries for GO). 

```
It's a simple system to add a message through REST API then produce it in Apache and process it in consumer. It can be any time-taking process like saving it data store and performing aggregation or some computation.
```

### Setup

1. Install Docker and Docker Compose

2. Run `docker-compose up -d` with `make up` in the root directory. This will start Apache Kafka and Zookeeper

3. Install dependencies

4. Run `go run producer/main.go` with `make run-producer` to start the producer which is a REST API listening on port 3000

5. Run `go run consumer/main.go` with `make run-consumer` to start the consumer

### Test it out!

Send a POST request to `localhost:3000`

This will produce a message in Apache Kafka and the consumer will process it.

```bash
curl --location --request POST '0.0.0.0:3000/order' \
--header 'Content-Type: application/json' \
--data-raw '{ "customer_name":"alex", "product": "game" }'

curl --location --request POST '0.0.0.0:3000/order' \
--header 'Content-Type: application/json' \
--data-raw '{ "customer_name":"maria", "product": "food" }'
```