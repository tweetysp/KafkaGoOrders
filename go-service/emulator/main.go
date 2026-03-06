package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type KafkaProducer struct {
	producer     *kafka.Producer
	topic        string
	deliveryChan chan kafka.Event
}

// Создание нового продюсера
func NewKafkaProducer(brokers string, topic string) (*KafkaProducer, error) {
	// Конфигурация продюсера
	config := &kafka.ConfigMap{
		"bootstrap.servers":       brokers,
		"acks":                     "all",
		"retries":                  3,
		"retry.backoff.ms":         100,
		"message.timeout.ms":       5000,
		"enable.idempotence":       true,
		"compression.type":         "snappy",
		"queue.buffering.max.ms":   5,
		"batch.num.messages":       100,
		"client.id":                 "order-emulator",
		"security.protocol":         "plaintext",
	}

	// Создаем продюсера
	p, err := kafka.NewProducer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	// Канал для получения отчетов о доставке
	deliveryChan := make(chan kafka.Event, 10000)

	log.Printf("✅ Kafka producer initialized for topic: %s, brokers: %s", topic, brokers)
	
	return &KafkaProducer{
		producer:     p,
		topic:        topic,
		deliveryChan: deliveryChan,
	}, nil
}

// Отправка сообщения в Kafka
func (kp *KafkaProducer) SendMessage(ctx context.Context, key string, value []byte) error {
	// Создаем сообщение
	message := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &kp.topic,
			Partition: kafka.PartitionAny,
		},
		Key:   []byte(key),
		Value: value,
		Headers: []kafka.Header{
			{
				Key:   "source",
				Value: []byte("emulator"),
			},
			{
				Key:   "timestamp",
				Value: []byte(time.Now().Format(time.RFC3339)),
			},
			{
				Key:   "version",
				Value: []byte("1.0"),
			},
		},
		Timestamp: time.Now(),
	}

	// Очередь на отправку (неблокирующая)
	err := kp.producer.Produce(message, kp.deliveryChan)
	if err != nil {
		return fmt.Errorf("failed to queue message: %w", err)
	}

	// Ждем подтверждение доставки
	select {
	case <-ctx.Done():
		return ctx.Err()
	case event := <-kp.deliveryChan:
		switch ev := event.(type) {
		case *kafka.Message:
			if ev.TopicPartition.Error != nil {
				return fmt.Errorf("delivery failed: %w", ev.TopicPartition.Error)
			}
			log.Printf("✅ Message delivered to %s [%d] at offset %v", 
				*ev.TopicPartition.Topic, 
				ev.TopicPartition.Partition, 
				ev.TopicPartition.Offset)
			return nil
		default:
			return fmt.Errorf("unexpected event type: %v", ev)
		}
	}
}

// Асинхронная отправка (не ждет подтверждения)
func (kp *KafkaProducer) SendMessageAsync(key string, value []byte) error {
	message := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &kp.topic,
			Partition: kafka.PartitionAny,
		},
		Key:       []byte(key),
		Value:     value,
		Timestamp: time.Now(),
	}

	err := kp.producer.Produce(message, nil) // nil = без подтверждения
	if err != nil {
		return fmt.Errorf("failed to queue message: %w", err)
	}

	log.Printf("📤 Message queued: %s", key)
	return nil
}

// Обработка событий доставки (для асинхронного режима)
func (kp *KafkaProducer) HandleDeliveryEvents(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-kp.producer.Events():
				switch ev := event.(type) {
				case *kafka.Message:
					if ev.TopicPartition.Error != nil {
						log.Printf("❌ Delivery failed: %v", ev.TopicPartition.Error)
					} else {
						log.Printf("✅ Async message delivered to %s [%d] at offset %v",
							*ev.TopicPartition.Topic,
							ev.TopicPartition.Partition,
							ev.TopicPartition.Offset)
					}
				}
			}
		}
	}()
}

// Получение статистики (исправлено)
func (kp *KafkaProducer) GetStats() string {
	// Просто возвращаем строку с информацией о продюсере
	return fmt.Sprintf("Producer for topic: %s", kp.topic)
}

// Закрытие продюсера
func (kp *KafkaProducer) Close() {
	// Ждем завершения всех отправок
	kp.producer.Flush(5000) // 5 секунд максимум
	kp.producer.Close()
	close(kp.deliveryChan)
	log.Println("🔒 Kafka producer closed")
}

// Генерация JSON заказа
func generateOrderJSON(counter int) ([]byte, string, error) {
	timestamp := time.Now()
	orderID := fmt.Sprintf("order-%d-%d", timestamp.UnixNano(), counter)
	
	order := map[string]interface{}{
		"order_uid": orderID,
		"track_number": fmt.Sprintf("TRACK-%d", timestamp.UnixNano()),
		"entry": "WBIL",
		"delivery": map[string]interface{}{
			"name":    "Test Testov",
			"phone":   "+9720000000",
			"zip":     "2639809",
			"city":    "Kiryat Mozkin",
			"address": "Ploshad Mira 15",
			"region":  "Kraiot",
			"email":   "test@gmail.com",
		},
		"payment": map[string]interface{}{
			"transaction":   orderID,
			"request_id":    "",
			"currency":      "USD",
			"provider":      "wbpay",
			"amount":        1817,
			"payment_dt":    timestamp.Unix(),
			"bank":          "alpha",
			"delivery_cost": 1500,
			"goods_total":   317,
			"custom_fee":    0,
		},
		"items": []interface{}{
			map[string]interface{}{
				"chrt_id":      9934930 + counter,
				"track_number": fmt.Sprintf("TRACK-%d", timestamp.UnixNano()),
				"price":        453,
				"rid":          fmt.Sprintf("rid-%d", timestamp.UnixNano()),
				"name":         "Mascaras",
				"sale":         30,
				"size":         "0",
				"total_price":  317,
				"nm_id":        2389212,
				"brand":        "Vivienne Sabo",
				"status":       202,
			},
		},
		"locale":              "en",
		"internal_signature":  "",
		"customer_id":         "test",
		"delivery_service":    "meest",
		"shardkey":            "9",
		"sm_id":               99,
		"date_created":        timestamp.Format(time.RFC3339),
		"oof_shard":           "1",
	}

	orderJSON, err := json.MarshalIndent(order, "", "  ")
	if err != nil {
		return nil, "", fmt.Errorf("failed to marshal order: %w", err)
	}

	return orderJSON, orderID, nil
}

func main() {
	// Настройки из переменных окружения
	intervalSeconds, _ := strconv.Atoi(os.Getenv("INTERVAL"))
	if intervalSeconds == 0 {
		intervalSeconds = 5
	}

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		kafkaBrokers = "kafka:9092"
	}

	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	if kafkaTopic == "" {
		kafkaTopic = "orders"
	}

	log.Println("🚀 Starting Order Emulator Service (Confluent Kafka)")
	log.Printf("📊 Configuration:")
	log.Printf("   - Kafka Brokers: %s", kafkaBrokers)
	log.Printf("   - Kafka Topic: %s", kafkaTopic)
	log.Printf("   - Interval: %d seconds", intervalSeconds)

	// Создаем продюсера
	producer, err := NewKafkaProducer(kafkaBrokers, kafkaTopic)
	if err != nil {
		log.Fatalf("❌ Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	// Контекст для graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Запускаем обработчик событий доставки (для асинхронного режима)
	producer.HandleDeliveryEvents(ctx)

	// Обработка сигналов
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Таймер для периодической отправки
	ticker := time.NewTicker(time.Duration(intervalSeconds) * time.Second)
	defer ticker.Stop()

	counter := 1
	log.Printf("⏱️  Will send orders every %d seconds", intervalSeconds)
	log.Println("📨 Press Ctrl+C to stop")

	// Проверяем подключение к Kafka (исправлено)
	log.Println("🔍 Checking Kafka connection...")
	
	// Пытаемся получить метаданные для проверки подключения
	_, err = producer.producer.GetMetadata(&kafkaTopic, false, 5000)
	if err != nil {
		log.Printf("⚠️ Warning: Could not connect to Kafka: %v", err)
		log.Printf("📝 Will continue and try to send messages anyway")
	} else {
		log.Printf("✅ Successfully connected to Kafka")
		
		// Проверяем существование топика отдельно
		metadata, _ := producer.producer.GetMetadata(&kafkaTopic, false, 2000)
		if topicMeta, ok := metadata.Topics[kafkaTopic]; ok {
			partitionCount := len(topicMeta.Partitions)
			log.Printf("📊 Topic '%s' exists with %d partitions", kafkaTopic, partitionCount)
		} else {
			log.Printf("📝 Topic '%s' will be auto-created on first message", kafkaTopic)
		}
	}

	// Отправляем первый заказ сразу
	if err := sendOrder(ctx, producer, counter); err != nil {
		log.Printf("❌ Failed to send initial order: %v", err)
	} else {
		counter++
	}

	// Основной цикл
	run := true
	for run {
		select {
		case <-ctx.Done():
			run = false
		case <-ticker.C:
			if err := sendOrder(ctx, producer, counter); err != nil {
				log.Printf("❌ Failed to send order: %v", err)
			} else {
				counter++
			}
		case <-sigChan:
			log.Println("📥 Shutdown signal received")
			run = false
		}
	}

	log.Println("🛑 Shutting down gracefully...")
	time.Sleep(2 * time.Second)
	log.Println("👋 Emulator stopped")
}

func sendOrder(ctx context.Context, producer *KafkaProducer, counter int) error {
	// Генерируем JSON заказа
	orderJSON, orderID, err := generateOrderJSON(counter)
	if err != nil {
		return fmt.Errorf("generate order failed: %w", err)
	}

	log.Printf("📦 Sending order #%d: %s (size: %d bytes)", 
		counter, orderID, len(orderJSON))
	
	// Отправляем в Kafka (синхронно с подтверждением)
	if err := producer.SendMessage(ctx, orderID, orderJSON); err != nil {
		// Можно переключиться на асинхронный режим при ошибках
		log.Printf("⚠️ Sync send failed, trying async: %v", err)
		return producer.SendMessageAsync(orderID, orderJSON)
	}
	
	return nil
}