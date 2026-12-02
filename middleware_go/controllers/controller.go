package controllers

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"monolito-go/config"
	"monolito-go/models"
)

type MensajeTarea struct {
	TareaID         uint    `json:"tarea_id"`
	Modelo          string  `json:"modelo"`
	TasaAprendizaje float64 `json:"tasa_aprendizaje"`
	Profundidad     int32   `json:"profundidad"`
	TraceParent     string  `json:"traceparent"`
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

	tareasEncoladas = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "middleware_tareas_encoladas_total",
		Help: "Total de tareas enviadas a Kafka por middleware",
	})
	resultadosRecibidos = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "middleware_resultados_recibidos_total",
		Help: "Total de resultados recibidos de Kafka por middleware",
	})
)

func init() {
	prometheus.MustRegister(tareasEncoladas, resultadosRecibidos)
}

func IniciarKafka() {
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
			log.Println("Esperando Kafka")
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

	log.Println("Escuchando Kafka")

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
			resultadosRecibidos.Inc()
			log.Printf("Tarea %d: %.2f (%s)", res.TareaID, res.PrecisionFinal, workerNombre)
		}
	}
}

func VerDashboard(c *gin.Context) {
	var resultados []models.Hiperparametro
	config.DB.Order("id asc").Find(&resultados)
	c.JSON(http.StatusOK, resultados)
}

func IniciarOptimizacion(c *gin.Context) {
	IniciarKafka()

	ctx, span := otel.Tracer("middleware").Start(c.Request.Context(), "middleware.iniciar_optimizacion")
	defer span.End()

	redondear := func(v float64) float64 {
		return math.Round(v*100) / 100
	}

	type combo struct {
		Modelo      string
		Tasa        float64
		Profundidad int
	}

	var combinaciones []combo
	for i := 0; i < 3; i++ {
		combinaciones = append(combinaciones, combo{
			Modelo:      "lineal",
			Tasa:        redondear(0.01 + rand.Float64()*30.0),
			Profundidad: 1,
		})
	}
	for i := 0; i < 3; i++ {
		combinaciones = append(combinaciones, combo{
			Modelo:      "polinomial",
			Tasa:        redondear(0.01 + rand.Float64()*5.0),
			Profundidad: 2 + rand.Intn(4),
		})
	}
	for i := 0; i < 3; i++ {
		combinaciones = append(combinaciones, combo{
			Modelo:      "boosting",
			Tasa:        redondear(0.02 + rand.Float64()*0.33),
			Profundidad: 1 + rand.Intn(6),
		})
	}

	for _, comb := range combinaciones {
		tarea := models.Hiperparametro{
			Modelo:           comb.Modelo,
			TasaAprendizaje:  comb.Tasa,
			ProfundidadArbol: comb.Profundidad,
			Estimadores:      80,
			Estado:           "Procesando",
		}
		config.DB.Create(&tarea)
		tareasEncoladas.Inc()

		taskCtx, taskSpan := otel.Tracer("middleware").Start(ctx, "middleware.encolar_tarea")
		taskSpan.SetAttributes(
			attribute.Int("tarea.id", int(tarea.ID)),
			attribute.String("ml.modelo", comb.Modelo),
		)
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(taskCtx, carrier)
		traceParent := carrier["traceparent"]
		taskSpan.End()

		go func(id uint, modelo string, tasa float64, prof int, tp string) {
			evento := MensajeTarea{
				TareaID:         id,
				Modelo:          modelo,
				TasaAprendizaje: tasa,
				Profundidad:     int32(prof),
				TraceParent:     tp,
			}
			bytesEvento, _ := json.Marshal(evento)

			err := kafkaWriter.WriteMessages(context.Background(), kafka.Message{
				Value: bytesEvento,
			})
			if err != nil {
				log.Println("Error Kafka:", err)
				config.DB.Model(&models.Hiperparametro{}).Where("id = ?", id).Update("estado", "Error")
			}
		}(tarea.ID, comb.Modelo, comb.Tasa, comb.Profundidad, traceParent)
	}

	c.JSON(http.StatusOK, gin.H{"mensaje": "tareas encoladas en Kafka, revisa la tabla en unos segundos"})
}
