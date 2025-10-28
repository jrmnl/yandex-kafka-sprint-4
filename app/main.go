package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	cfg := LoadConfig()
	ctx, _ := signal.NotifyContext(context.Background(), os.Interrupt)

	WaitTopics(ctx, cfg.BootstrapServers, cfg.OrdersTopic, cfg.UsersTopic)

	var wg sync.WaitGroup
	wg.Go(func() {
		ConsumeAndPrint(ctx, cfg.BootstrapServers, cfg.GroupId, cfg.OrdersTopic, cfg.UsersTopic)
	})
	wg.Wait()
	log.Println("Завершено")
}

func ConsumeAndPrint(ctx context.Context, bootstrapServers string, groupId string, topics ...string) {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  bootstrapServers,
		"group.id":           groupId,
		"session.timeout.ms": 6000,
		"enable.auto.commit": true,
		"auto.offset.reset":  "earliest"})

	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %s\n", err)
	}

	defer consumer.Close()

	err = consumer.SubscribeTopics(topics, nil)
	if err != nil {
		log.Fatalf("SingleConsumer: Ошибка при подписке консьюмера: %s\n", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
			msg, err := consumer.ReadMessage(1 * time.Second)
			if err != nil {
				if !err.(kafka.Error).IsTimeout() {
					log.Printf("Ошибка кафки: %v\n", err)
				}
			} else {
				log.Printf("Сообщение: %s\n", msg.Value)
			}
		}
	}
}

func LoadConfig() *Config {
	cfg := &Config{
		BootstrapServers: getEnv("BOOTSTRAP_SERVERS", "kafka-broker:9094"),
		OrdersTopic:      getEnv("ORDERS_TOPIC", "marketplace.public.orders"),
		UsersTopic:       getEnv("USERS_TOPIC", "marketplace.public.users"),
		GroupId:          getEnv("CONSUMER_GROUP_ID", "yandex4_consumer"),
	}
	return cfg
}

type Config struct {
	BootstrapServers string
	OrdersTopic      string
	UsersTopic       string
	GroupId          string
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// Ждет создание топика в кафке
func WaitTopics(ctx context.Context, bootstrapServers string, topics ...string) {
	config := &kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
	}

	admin, err := kafka.NewAdminClient(config)
	if err != nil {
		log.Fatalf("Waiter: Не создать AdminClient: %v\n", err)
	}
	defer admin.Close()

	for {
		select {
		case <-ctx.Done():
			log.Fatalln("Отмена приложения")
		default:
			topicMap := make(map[string]bool)
			for _, topic := range topics {
				topicMap[topic] = checkTopicExists(admin, topic)
			}

			if allTrue(topicMap) {
				return
			}
			log.Println("Ожидаем создание топика")
			time.Sleep(2 * time.Second)
		}
	}
}

func allTrue(m map[string]bool) bool {
	for _, v := range m {
		if !v {
			return false
		}
	}
	return true
}

func checkTopicExists(admin *kafka.AdminClient, topic string) bool {
	metadata, err := admin.GetMetadata(&topic, false, 200)
	if err != nil {
		log.Printf("Waiter: не получилось получить метаданные %v\n", err)
		return false
	}

	_, exists := metadata.Topics[topic]
	return exists
}
