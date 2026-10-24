package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
	"monolito-go/config"
	"monolito-go/models"
)

type MensajeTarea struct {
	TareaID         uint    `json:"tarea_id"`
	TasaAprendizaje float64 `json:"tasa_aprendizaje"`
	Profundidad     int32   `json:"profundidad"`
}

type MensajeResultado struct {
	TareaID        uint    `json:"tarea_id"`
	PrecisionFinal float64 `json:"precision_final"`
	WorkerID       string  `json:"worker_id"`
	Estado         string  `json:"estado"`
}

var (
	kafkaWriter *kafka.Writer
	once        sync.Once
)

func iniciarKafka() {
	once.Do(func() {
		for {
			conn, err := kafka.Dial("tcp", "kafka:9092")
			if err == nil {
				_ = conn.CreateTopics(
					kafka.TopicConfig{Topic: "tareas_entrenamiento", NumPartitions: 3, ReplicationFactor: 1},
					kafka.TopicConfig{Topic: "resultados_entrenamiento", NumPartitions: 3, ReplicationFactor: 1},
				)
				conn.Close()
				break
			}
			fmt.Println("Middleware esperando a Kafka")
			time.Sleep(2 * time.Second)
		}

		kafkaWriter = &kafka.Writer{
			Addr:     kafka.TCP("kafka:9092"),
			Topic:    "tareas_entrenamiento",
			Balancer: &kafka.LeastBytes{},
		}

		go escucharResultadosKafka()
	})
}

func escucharResultadosKafka() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"kafka:9092"},
		Topic:    "resultados_entrenamiento",
		GroupID:  "grupo-middleware",
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	fmt.Println("Middleware escuchando a Kafka")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}

		var res MensajeResultado
		if err := json.Unmarshal(msg.Value, &res); err == nil {
			workerNombre := res.WorkerID
			if workerNombre == "" {
				workerNombre = "Desconocido"
			}

			tareaActualizada := models.Hiperparametro{
				Estado:         res.Estado,
				PrecisionFinal: res.PrecisionFinal,
				WorkerAsignado: workerNombre,
			}

			config.DB.Model(&models.Hiperparametro{}).Where("id = ?", res.TareaID).Updates(tareaActualizada)
		}
	}
}

func VerDashboard(c *gin.Context) {
	var resultados []models.Hiperparametro
	config.DB.Order("id asc").Find(&resultados)
	c.JSON(http.StatusOK, resultados)
}

func IniciarOptimizacion(c *gin.Context) {
	iniciarKafka()

	for i := 1; i <= 9; i++ {
		tarea := models.Hiperparametro{
			TasaAprendizaje:  0.01,
			ProfundidadArbol: 5,
			Estimadores:      100,
			Estado:           "Procesando",
		}
		config.DB.Create(&tarea)

		go func(id uint) {
			evento := MensajeTarea{
				TareaID:         id,
				TasaAprendizaje: 0.01,
				Profundidad:     5,
			}
			bytesEvento, _ := json.Marshal(evento)

			err := kafkaWriter.WriteMessages(context.Background(), kafka.Message{
				Value: bytesEvento,
			})
			if err != nil {
				fmt.Println("Error enviando tarea a Kafka:", err)
				config.DB.Model(&models.Hiperparametro{}).Where("id = ?", id).Update("estado", "Error")
			}
		}(tarea.ID)
	}

	c.JSON(http.StatusOK, gin.H{"mensaje": "tareas encoladas en Kafka, revisa la tabla en unos segundos"})
}