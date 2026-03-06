package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings" // ДОБАВЛЕН импорт
	"sync"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	_ "github.com/lib/pq"
)

// Модели данных (полностью соответствуют вашему JSON)
type Delivery struct {
	Name    string `json:"name"`
	Phone   string `json:"phone"`
	Zip     string `json:"zip"`
	City    string `json:"city"`
	Address string `json:"address"`
	Region  string `json:"region"`
	Email   string `json:"email"`
}

type Payment struct {
	Transaction  string `json:"transaction"`
	RequestID    string `json:"request_id"`
	Currency     string `json:"currency"`
	Provider     string `json:"provider"`
	Amount       int    `json:"amount"`
	PaymentDt    int64  `json:"payment_dt"`
	Bank         string `json:"bank"`
	DeliveryCost int    `json:"delivery_cost"`
	GoodsTotal   int    `json:"goods_total"`
	CustomFee    int    `json:"custom_fee"`
}

type Item struct {
	ChrtID      int    `json:"chrt_id"`
	TrackNumber string `json:"track_number"`
	Price       int    `json:"price"`
	Rid         string `json:"rid"`
	Name        string `json:"name"`
	Sale        int    `json:"sale"`
	Size        string `json:"size"`
	TotalPrice  int    `json:"total_price"`
	NmID        int    `json:"nm_id"`
	Brand       string `json:"brand"`
	Status      int    `json:"status"`
}

type Order struct {
	OrderUID          string    `json:"order_uid"`
	TrackNumber       string    `json:"track_number"`
	Entry             string    `json:"entry"`
	Delivery          Delivery  `json:"delivery"`
	Payment           Payment   `json:"payment"`
	Items             []Item    `json:"items"`
	Locale            string    `json:"locale"`
	InternalSignature string    `json:"internal_signature"`
	CustomerID        string    `json:"customer_id"`
	DeliveryService   string    `json:"delivery_service"`
	Shardkey          string    `json:"shardkey"`
	SmID              int       `json:"sm_id"`
	DateCreated       time.Time `json:"date_created"`
	OofShard          string    `json:"oof_shard"`
}

// Cache - потокобезопасный кэш в памяти
type Cache struct {
	mu     sync.RWMutex
	orders map[string]Order
}

func NewCache() *Cache {
	return &Cache{
		orders: make(map[string]Order),
	}
}

func (c *Cache) Set(key string, value Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.orders[key] = value
	log.Printf("💾 Cache: добавлен заказ %s, всего в кэше: %d", key, len(c.orders))
}

func (c *Cache) Get(key string) (Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	order, ok := c.orders[key]
	return order, ok
}

func (c *Cache) GetAll() map[string]Order {
	c.mu.RLock()
	defer c.mu.RUnlock()
	// Возвращаем копию
	orders := make(map[string]Order, len(c.orders))
	for k, v := range c.orders {
		orders[k] = v
	}
	return orders
}

func (c *Cache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.orders)
}

// GetExamples возвращает несколько примеров ID из кэша
func (c *Cache) GetExamples(limit int) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	examples := make([]string, 0, limit)
	count := 0
	for id := range c.orders {
		if count < limit {
			examples = append(examples, id)
			count++
		} else {
			break
		}
	}
	return examples
}

// ConsumerService - главный сервис-потребитель
type ConsumerService struct {
	consumer *kafka.Consumer
	db       *sql.DB
	cache    *Cache
	topic    string
	run      bool
	stats    *ConsumerStats
}

type ConsumerStats struct {
	mu              sync.RWMutex
	messagesTotal   int64
	messagesSuccess int64
	messagesFailed  int64
	lastMessageTime time.Time
	lastError       string
}

func NewConsumerStats() *ConsumerStats {
	return &ConsumerStats{
		lastMessageTime: time.Now(),
	}
}

func (s *ConsumerStats) IncTotal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messagesTotal++
	s.lastMessageTime = time.Now()
}

func (s *ConsumerStats) IncSuccess() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messagesSuccess++
}

func (s *ConsumerStats) IncFailed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messagesFailed++
	if err != nil {
		s.lastError = err.Error()
	}
}

func (s *ConsumerStats) String() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return fmt.Sprintf("📊 Статистика: всего=%d, успех=%d, ошибок=%d, последняя ошибка: %v",
		s.messagesTotal, s.messagesSuccess, s.messagesFailed, s.lastError)
}

// NewConsumerService создает новый сервис-потребитель
func NewConsumerService(kafkaBrokers, kafkaTopic, groupID string, db *sql.DB) (*ConsumerService, error) {
	// Конфигурация потребителя Kafka
	config := &kafka.ConfigMap{
		"bootstrap.servers":        kafkaBrokers,
		"group.id":                 groupID,
		"auto.offset.reset":        "earliest",
		"enable.auto.commit":       false,
		"enable.partition.eof":     false,
		"session.timeout.ms":       6000,
		"max.poll.interval.ms":     300000,
		"fetch.min.bytes":          1,
		"fetch.wait.max.ms":        500,
		"queued.min.messages":      1000,
	}

	// Создаем потребителя
	consumer, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	// Подписываемся на топик
	err = consumer.SubscribeTopics([]string{kafkaTopic}, nil)
	if err != nil {
		consumer.Close()
		return nil, fmt.Errorf("failed to subscribe: %w", err)
	}

	log.Printf("✅ Kafka consumer created for topic: %s, group: %s", kafkaTopic, groupID)

	return &ConsumerService{
		consumer: consumer,
		db:       db,
		cache:    NewCache(),
		topic:    kafkaTopic,
		run:      true,
		stats:    NewConsumerStats(),
	}, nil
}

// восстановитьКэш загружает все заказы из БД в кэш при старте
func (s *ConsumerService) восстановитьКэш() error {
	log.Println("🔄 Восстановление кэша из базы данных...")

	rows, err := s.db.Query(`
		SELECT 
			order_uid, track_number, entry, locale, 
			internal_signature, customer_id, delivery_service,
			shardkey, sm_id, date_created, oof_shard,
			delivery, payment
		FROM orders
		ORDER BY date_created DESC
		LIMIT 1000
	`)
	if err != nil {
		return fmt.Errorf("query failed: %w", err)
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var order Order
		var deliveryJSON, paymentJSON []byte

		err := rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry,
			&order.Locale, &order.InternalSignature, &order.CustomerID,
			&order.DeliveryService, &order.Shardkey, &order.SmID,
			&order.DateCreated, &order.OofShard,
			&deliveryJSON, &paymentJSON,
		)
		if err != nil {
			log.Printf("⚠️ Ошибка сканирования заказа: %v", err)
			continue
		}

		// Парсим JSON поля обратно в структуры
		if err := json.Unmarshal(deliveryJSON, &order.Delivery); err != nil {
			log.Printf("⚠️ Ошибка парсинга delivery: %v", err)
			continue
		}
		if err := json.Unmarshal(paymentJSON, &order.Payment); err != nil {
			log.Printf("⚠️ Ошибка парсинга payment: %v", err)
			continue
		}

		// Загружаем товары для заказа
		itemRows, err := s.db.Query(`
			SELECT chrt_id, track_number, price, rid, name, sale, size, 
			       total_price, nm_id, brand, status
			FROM items WHERE order_uid = $1
		`, order.OrderUID)
		if err != nil {
			log.Printf("⚠️ Ошибка загрузки товаров: %v", err)
			continue
		}

		var items []Item
		for itemRows.Next() {
			var item Item
			err := itemRows.Scan(
				&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid,
				&item.Name, &item.Sale, &item.Size, &item.TotalPrice,
				&item.NmID, &item.Brand, &item.Status,
			)
			if err != nil {
				log.Printf("⚠️ Ошибка сканирования товара: %v", err)
				continue
			}
			items = append(items, item)
		}
		itemRows.Close()
		order.Items = items

		s.cache.Set(order.OrderUID, order)
		count++
	}

	log.Printf("✅ Кэш восстановлен: загружено %d заказов", count)
	return nil
}

// сохранитьВБД сохраняет заказ в PostgreSQL с JSONB полями
func (s *ConsumerService) сохранитьВБД(order Order) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Сериализуем delivery и payment в JSON
	deliveryJSON, err := json.Marshal(order.Delivery)
	if err != nil {
		return fmt.Errorf("marshal delivery: %w", err)
	}
	paymentJSON, err := json.Marshal(order.Payment)
	if err != nil {
		return fmt.Errorf("marshal payment: %w", err)
	}

	// Вставляем или обновляем заказ (с JSONB полями)
	_, err = tx.Exec(`
		INSERT INTO orders (
			order_uid, track_number, entry, locale, internal_signature,
			customer_id, delivery_service, shardkey, sm_id, date_created,
			oof_shard, delivery, payment
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (order_uid) DO UPDATE SET
			track_number = EXCLUDED.track_number,
			entry = EXCLUDED.entry,
			delivery = EXCLUDED.delivery,
			payment = EXCLUDED.payment,
			date_created = EXCLUDED.date_created
	`,
		order.OrderUID, order.TrackNumber, order.Entry, order.Locale,
		order.InternalSignature, order.CustomerID, order.DeliveryService,
		order.Shardkey, order.SmID, order.DateCreated, order.OofShard,
		deliveryJSON, paymentJSON,
	)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	// Удаляем старые товары
	_, err = tx.Exec(`DELETE FROM items WHERE order_uid = $1`, order.OrderUID)
	if err != nil {
		return fmt.Errorf("delete old items: %w", err)
	}

	// Вставляем новые товары
	for _, item := range order.Items {
		_, err = tx.Exec(`
			INSERT INTO items (
				order_uid, chrt_id, track_number, price, rid, name,
				sale, size, total_price, nm_id, brand, status
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		`,
			order.OrderUID, item.ChrtID, item.TrackNumber, item.Price,
			item.Rid, item.Name, item.Sale, item.Size, item.TotalPrice,
			item.NmID, item.Brand, item.Status,
		)
		if err != nil {
			return fmt.Errorf("insert item: %w", err)
		}
	}

	// Коммитим транзакцию
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

// обработкаСообщения обрабатывает одно сообщение из Kafka
func (s *ConsumerService) обработкаСообщения(msg *kafka.Message) error {
	s.stats.IncTotal()

	log.Printf("📥 Получено сообщение: topic=%s, partition=%d, offset=%d, key=%s",
		*msg.TopicPartition.Topic, msg.TopicPartition.Partition,
		msg.TopicPartition.Offset, string(msg.Key))

	// Парсим заказ
	var order Order
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		s.stats.IncFailed(err)
		log.Printf("❌ Ошибка парсинга JSON: %v", err)
		log.Printf("📄 Проблемное сообщение: %s", string(msg.Value))
		return nil // Невалидное сообщение - коммитим
	}

	// Валидация обязательных полей
	if order.OrderUID == "" {
		err := fmt.Errorf("пустой order_uid")
		s.stats.IncFailed(err)
		log.Printf("❌ Пропущено сообщение без order_uid")
		return nil
	}

	// Сохраняем в БД
	if err := s.сохранитьВБД(order); err != nil {
		s.stats.IncFailed(err)
		log.Printf("❌ Ошибка сохранения в БД: %v", err)
		return err // Возвращаем ошибку - сообщение НЕ коммитим
	}

	// Сохраняем в кэш
	s.cache.Set(order.OrderUID, order)
	s.stats.IncSuccess()

	log.Printf("✅ Заказ %s успешно обработан", order.OrderUID)
	return nil
}

// Start запускает цикл потребления сообщений
func (s *ConsumerService) Start(ctx context.Context) error {
	log.Println("🚀 Consumer started, waiting for messages...")

	for s.run {
		select {
		case <-ctx.Done():
			log.Println("⏹️ Context cancelled, stopping consumer...")
			s.run = false
			continue
		default:
			// Читаем сообщение с таймаутом
			msg, err := s.consumer.ReadMessage(1000 * time.Millisecond)
			if err != nil {
				// Не ошибка, просто нет сообщений
				if err.(kafka.Error).Code() == kafka.ErrTimedOut {
					continue
				}
				// Другие ошибки
				log.Printf("⚠️ Kafka error: %v", err)
				continue
			}

			// Обрабатываем сообщение
			if err := s.обработкаСообщения(msg); err != nil {
				log.Printf("⚠️ Ошибка обработки, сообщение НЕ будет закоммичено: %v", err)
				continue
			}

			// Коммитим смещение после успешной обработки
			if _, err := s.consumer.CommitMessage(msg); err != nil {
				log.Printf("⚠️ Ошибка коммита: %v", err)
			} else {
				log.Printf("💾 Offset %d закоммичен", msg.TopicPartition.Offset)
			}
		}
	}

	return nil
}

// Stop останавливает потребителя
func (s *ConsumerService) Stop() {
	s.run = false
	if s.consumer != nil {
		s.consumer.Close()
	}
	log.Println("🛑 Consumer stopped")
}

// GetOrderByID возвращает заказ по ID (сначала из кэша, потом из БД)
func (s *ConsumerService) GetOrderByID(orderUID string) (*Order, error) {
	// Легкое логирование для отслеживания
	log.Printf("🔍 Запрос заказа: %s", orderUID)
	
	// Сначала проверяем кэш
	if order, found := s.cache.Get(orderUID); found {
		log.Printf("✅ Заказ %s из кэша", orderUID)  // Одна строка для отслеживания попаданий
		return &order, nil
	}

	// Если нет в кэше, ищем в БД
	log.Printf("📦 Заказ %s не в кэше, ищем в БД", orderUID)

	var order Order
	var deliveryJSON, paymentJSON []byte

	err := s.db.QueryRow(`
		SELECT 
			order_uid, track_number, entry, locale, internal_signature,
			customer_id, delivery_service, shardkey, sm_id, date_created,
			oof_shard, delivery, payment
		FROM orders WHERE order_uid = $1
	`, orderUID).Scan(
		&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale,
		&order.InternalSignature, &order.CustomerID, &order.DeliveryService,
		&order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
		&deliveryJSON, &paymentJSON,
	)

	if err == sql.ErrNoRows {
		log.Printf("❌ Заказ %s не найден в БД", orderUID)
		return nil, fmt.Errorf("order not found")
	} else if err != nil {
		log.Printf("❌ Ошибка БД: %v", err)
		return nil, fmt.Errorf("database error: %w", err)
	}

	// Парсим JSON поля
	if err := json.Unmarshal(deliveryJSON, &order.Delivery); err != nil {
		return nil, fmt.Errorf("parse delivery: %w", err)
	}
	if err := json.Unmarshal(paymentJSON, &order.Payment); err != nil {
		return nil, fmt.Errorf("parse payment: %w", err)
	}

	// Загружаем товары
	rows, err := s.db.Query(`
		SELECT chrt_id, track_number, price, rid, name, sale, size, 
		       total_price, nm_id, brand, status
		FROM items WHERE order_uid = $1
	`, orderUID)
	if err != nil {
		return nil, fmt.Errorf("query items: %w", err)
	}
	defer rows.Close()

	var items []Item
	for rows.Next() {
		var item Item
		err := rows.Scan(
			&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid,
			&item.Name, &item.Sale, &item.Size, &item.TotalPrice,
			&item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			return nil, fmt.Errorf("scan item: %w", err)
		}
		items = append(items, item)
	}
	order.Items = items

	// Добавляем в кэш для будущих запросов
	log.Printf("💾 Добавляем заказ %s в кэш (из БД)", orderUID)
	s.cache.Set(orderUID, order)

	return &order, nil
}

// GetStats возвращает статистику с примерами ID заказов
func (s *ConsumerService) GetStats() string {
	stats := fmt.Sprintf("%s, кэш: %d записей", s.stats.String(), s.cache.Size())
	
	// Получаем примеры ID из кэша
	examples := s.cache.GetExamples(5)
	if len(examples) > 0 {
		return fmt.Sprintf("%s\n📋 Примеры: %s", stats, strings.Join(examples, ", "))
	}
	
	return stats
}

// startHTTPServer запускает HTTP сервер для API
func startHTTPServer(consumer *ConsumerService, port string) {
	http.HandleFunc("/order/", func(w http.ResponseWriter, r *http.Request) {
		orderUID := r.URL.Path[len("/order/"):]
		if orderUID == "" {
			http.Error(w, "order_uid required", http.StatusBadRequest)
			return
		}

		log.Printf("🌐 HTTP запрос: /order/%s", orderUID)
		order, err := consumer.GetOrderByID(orderUID)
		if err != nil {
			log.Printf("❌ HTTP ошибка: %v", err)
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(order)
		log.Printf("✅ HTTP ответ отправлен для заказа %s", orderUID)
	})

	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "%s\n", consumer.GetStats())
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	log.Printf("🌐 HTTP server listening on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func main() {
	// Настройки из переменных окружения
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		kafkaBrokers = "kafka:9092"
	}

	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	if kafkaTopic == "" {
		kafkaTopic = "orders"
	}

	kafkaGroupID := os.Getenv("KAFKA_GROUP_ID")
	if kafkaGroupID == "" {
		kafkaGroupID = "order-consumer-group"
	}

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://orders_service_user:service_user_123@postgres:5432/order_service_db?sslmode=disable"
	}

	httpPort := os.Getenv("PORT")
	if httpPort == "" {
		httpPort = "8081"
	}

	log.Println("🚀 Starting Order Consumer Service")
	log.Printf("📊 Configuration:")
	log.Printf("   - Kafka Brokers: %s", kafkaBrokers)
	log.Printf("   - Kafka Topic: %s", kafkaTopic)
	log.Printf("   - Kafka Group: %s", kafkaGroupID)
	log.Printf("   - Database: %s", dbURL)
	log.Printf("   - HTTP Port: %s", httpPort)

	// Подключение к PostgreSQL
	db, err := sql.Open("postgres", dbURL)
	if err != nil {
		log.Fatalf("❌ Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Настройка пула соединений
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	// Проверка подключения
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("❌ Cannot ping database: %v", err)
	}
	log.Println("✅ Connected to PostgreSQL")

	// Создаем потребителя
	consumer, err := NewConsumerService(kafkaBrokers, kafkaTopic, kafkaGroupID, db)
	if err != nil {
		log.Fatalf("❌ Failed to create consumer: %v", err)
	}
	defer consumer.Stop()

	// Восстанавливаем кэш из БД
	if err := consumer.восстановитьКэш(); err != nil {
		log.Printf("⚠️ Warning: failed to restore cache: %v", err)
	}

	// Контекст для graceful shutdown
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()

	// Обработка сигналов
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Запускаем потребителя в горутине
	go func() {
		if err := consumer.Start(ctx); err != nil {
			log.Printf("⚠️ Consumer error: %v", err)
		}
	}()

	// Запускаем HTTP сервер для API
	go startHTTPServer(consumer, httpPort)

	// Ждем сигнала
	sig := <-sigChan
	log.Printf("📥 Received signal: %v", sig)

	// Graceful shutdown
	log.Println("🛑 Shutting down...")
	cancel()
	time.Sleep(2 * time.Second)
	log.Println("👋 Consumer stopped")
}