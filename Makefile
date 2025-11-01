up:
	docker-compose up -d

down:
	docker-compose down

run-producer:
	go run producer/main.go

run-consumer:
	go run consumer/main.go