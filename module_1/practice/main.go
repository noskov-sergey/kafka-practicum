package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// Таймаут для запроса
const timeoutMs = 1000

// Item – структура, описывающая продукт в заказе
type Item struct {
	ProductID string  `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

// Order – структура, описывающая заказ с продуктами
type Order struct {
	Offset     int     `json:"offset"`
	OrderID    string  `json:"order_id"`
	UserID     string  `json:"user_id"`
	Items      []Item  `json:"items"`
	TotalPrice float64 `json:"total_price"`
}

type App struct {
	consumer      *kafka.Reader
	batchConsumer *kafka.Reader
	producer      *kafka.Writer
}

func main() {

	fmt.Println(os.Args)
	// Проверяем, что количество параметров при запуске программы ровно 3
	if len(os.Args) != 3 {
		log.Fatalf("Пример использования: %s <bootstrap-servers> <topic>\n", os.Args[0])
	}

	// Парсим параметры и получаем адрес брокера и имя топика
	bootstrapServers := os.Args[1]
	topic := os.Args[2]

	conn, err := kafka.Dial("tcp", "localhost:9092")
	if err != nil {
		panic(err.Error())
	}
	defer conn.Close()

	// Создаём продюсера
	p := &kafka.Writer{
		Addr:     kafka.TCP(bootstrapServers),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}

	log.Printf("Продюсер создан %v\n", p)

	// Создаём консьюмера
	c := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{"localhost:9093", "localhost:9093", "localhost:9094"},
		Topic:     topic,
		Partition: 0,
		MaxBytes:  10e6, // 10MB
	})

	fmt.Printf("Консьюмер создан %v\n", c)

	// Создаём консьюмера пачек
	bc := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{"localhost:9093", "localhost:9093", "localhost:9094"},
		Topic:     topic,
		Partition: 0,
		MaxBytes:  10e6, // 10MB,
	})

	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %s\n", err)
	}

	fmt.Printf("Консьюмер создан %v\n", c)

	app := &App{
		consumer:      c,
		batchConsumer: bc,
		producer:      p,
	}

	go func() {
		// Канал доставки событий (информации об отправленном сообщении)

		for {
			Q1 := rand.IntN(50)
			P1 := float64(rand.IntN(9999))
			Q2 := rand.IntN(50)
			P2 := float64(rand.IntN(9999))
			// Создаём заказ
			value := &Order{
				OrderID: strconv.Itoa(rand.IntN(9999)),
				UserID:  strconv.Itoa(rand.IntN(9999)),
				Items: []Item{
					{ProductID: strconv.Itoa(rand.IntN(999)), Quantity: Q1, Price: P1},
					{ProductID: strconv.Itoa(rand.IntN(999)), Quantity: Q2, Price: P2},
				},
				TotalPrice: (P1 * float64(Q1)) + (P2 * float64(Q2)),
			}

			// Сериализуем заказ в массив
			payload, err := json.Marshal(value)
			if err != nil {
				log.Printf("Невозможно сериализовать заказ: %s\n", err)
				continue
			}

			// Отправляем сообщение в брокер
			err = app.producer.WriteMessages(context.Background(),
				kafka.Message{Key: []byte(topic), Value: payload})

			if err != nil {
				log.Printf("Ошибка при отправке сообщения: %v\n", err)
				time.Sleep(time.Duration(1000) * time.Millisecond)
				continue
			}
		}
	}()

	go func() {
		run := true
		// Запускаем бесконечный цикл
		for run {
			// Делаем запрос на считывание сообщения из брокера
			m, err := app.consumer.ReadMessage(context.Background())
			if err != nil {
				fmt.Printf("read message: %e", err)
				continue
			}

			value := Order{}
			err = json.Unmarshal(m.Value, &value)
			if err != nil {
				fmt.Printf("Ошибка десериализации: %s\n", err)
			} else {
				fmt.Printf("%% Получено сообщение в топик %s:\n%+v\n", m.Topic, value)
			}
			if m.Headers != nil {
				fmt.Printf("%% Заголовки: %v\n", m.Headers)
			}

		}
	}()

	go func() {
		run := true
		// Запускаем бесконечный цикл
		for run {
			// Делаем запрос на считывание сообщения из брокера
			m, err := app.consumer.ReadMessage(context.Background())
			if err != nil {
				fmt.Printf("read message: %e", err)
				continue
			}

			value := Order{}
			err = json.Unmarshal(m.Value, &value)
			if err != nil {
				fmt.Printf("Ошибка десериализации: %s\n", err)
			} else {
				fmt.Printf("%% Получено сообщение в топик %s:\n%+v\n", m.Topic, value)
			}
			if m.Headers != nil {
				fmt.Printf("%% Заголовки: %v\n", m.Headers)
			}

		}
	}()

	time.Sleep(time.Duration(timeoutMs) * time.Second)
}
