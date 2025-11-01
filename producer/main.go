package main

import (
	"encoding/json"
	"log"
	"net/http"

	"go-kafka-producer/consts"
	"go-kafka-producer/helpers"
	"go-kafka-producer/model"

	"github.com/IBM/sarama"
)

func main() {
	http.HandleFunc("/order", placeOrder)
	log.Fatal(http.ListenAndServe(":3000", nil))
}

// placeOrder handler to place a new order
func placeOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Invalid request method", http.StatusMethodNotAllowed)
		return
	}

	order := new(model.Order)
	if err := json.NewDecoder(r.Body).Decode(order); err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Convert order to bytes
	orderInBytes, err := json.Marshal(order)
	if err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Send the bytes to kafka
	err = PushOrderToQueue(consts.OrderTopic, orderInBytes)
	if err != nil {
		log.Println("Error pushing order to Kafka:", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Respond back to the user
	response := map[string]interface{}{
		"success": true,
		"msg":     "Order for " + order.CustomerName + " placed successfully!",
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Println("Error encoding response:", err)
		http.Error(w, "Error placing order", http.StatusInternalServerError)
		return
	}

}

// PushOrderToQueue sends the order message to the specified Kafka topic
func PushOrderToQueue(topic string, message []byte) error {
	brokers := []string{"localhost:9092"}
	// Create connection
	producer, err := helpers.ConnectProducer(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	// Create a new message
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(message),
	}

	// Send message
	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return err
	}

	log.Printf("Order is stored in topic(%s) | partition(%d) | offset(%d)\n", topic, partition, offset)
	return nil
}
