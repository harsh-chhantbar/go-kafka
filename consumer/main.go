package main

import (
	"go-kafka-consumer/consts"
	"go-kafka-consumer/helpers"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

func main() {
	msgCount := 0

	// Connect to Kafka brokers
	worker, err := helpers.ConnectConsumer([]string{"localhost:9092"})
	if err != nil {
		log.Println("Error connecting to Kafka:", err)
		panic(err)
	}

	// Start consuming messages from the specified partition.
	consumer, err := worker.ConsumePartition(consts.OrderTopic, 0, sarama.OffsetOldest)
	if err != nil {
		log.Println("Error starting message consumption:", err)
		panic(err)
	}

	log.Println("Consumer is running...")

	// Trap SIGINT to trigger a shutdown.
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	// Start a goroutine to consume messages
	doneCh := make(chan struct{})
	go func() {
		for {
			select {
			case err := <-consumer.Errors():
				log.Println("Error consuming message:", err)
				// You might want to handle the error appropriately here
				doneCh <- struct{}{}
			case msg := <-consumer.Messages():
				msgCount++
				log.Printf("Received order Count %d: | Topic(%s) | Message(%s) \n", msgCount, string(msg.Topic), string(msg.Value))
				order := string(msg.Value)
				log.Printf("Processing order: %s\n", order)
			case <-sigchan:
				log.Println("Interrupt is detected")
				doneCh <- struct{}{}
			}
		}
	}()

	<-doneCh
	log.Println("Shutting down consumer...")
	log.Println("Processed total", msgCount, "messages")

	// Close the consumer connection
	if err := worker.Close(); err != nil {
		log.Println("Error closing Kafka connection:", err)
		panic(err)
	}
}
