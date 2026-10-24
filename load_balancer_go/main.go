package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"time"

	pb "load_balancer/pb" 
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type ConsulService struct {
	Service struct {
		Address string `json:"Address"`
		Port    int    `json:"Port"`
	} `json:"Service"`
}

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

func Topicos() {
	for {
		conn, err := kafka.Dial("tcp", "kafka:9092")
		if err == nil {
			_ = conn.CreateTopics(
				kafka.TopicConfig{Topic: "tareas_entrenamiento", NumPartitions: 3, ReplicationFactor: 1},
				kafka.TopicConfig{Topic: "resultados_entrenamiento", NumPartitions: 3, ReplicationFactor: 1},
			)
			conn.Close()
			fmt.Println("Kafka listo en Load Balancer")
			break
		}
		fmt.Println("Esperando a que Kafka inicie")
		time.Sleep(3 * time.Second)
	}
}

func getHealthyWorker() string {
	resp, err := http.Get("http://consul:8500/v1/health/service/python-worker?passing=true")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()

	var nodos []ConsulService
	json.NewDecoder(resp.Body).Decode(&nodos)
	if len(nodos) == 0 {
		return ""
	}

	nodo := nodos[rand.Intn(len(nodos))]
	return net.JoinHostPort(nodo.Service.Address, fmt.Sprintf("%d", nodo.Service.Port))
}

func procesarTarea(tarea MensajeTarea, writer *kafka.Writer) {
	workerAddr := getHealthyWorker()
	res := MensajeResultado{TareaID: tarea.TareaID, Estado: "Completado"}

	if workerAddr == "" {
		res.Estado = "Error: Sin workers en Consul"
	} else {
		conn, err := grpc.Dial(workerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			res.Estado = "Error de conexión gRPC"
		} else {
			defer conn.Close()
			client := pb.NewMLWorkerClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			grpcResp, err := client.Entrenar(ctx, &pb.ParametrosRequest{
				TasaAprendizaje: tarea.TasaAprendizaje,
				Profundidad:     tarea.Profundidad,
			})
			if err != nil {
				res.Estado = "Error en entrenamiento gRPC"
			} else {
				res.PrecisionFinal = grpcResp.PrecisionFinal
				res.WorkerID = grpcResp.WorkerId
			}
		}
	}

	bytesRes, _ := json.Marshal(res)
	_ = writer.WriteMessages(context.Background(), kafka.Message{
		Value: bytesRes,
	})
}

func main() {
	Topicos()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"kafka:9092"},
		Topic:    "tareas_entrenamiento",
		GroupID:  "grupo-load-balancer",
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	writer := &kafka.Writer{
		Addr:     kafka.TCP("kafka:9092"),
		Topic:    "resultados_entrenamiento",
		Balancer: &kafka.LeastBytes{},
	}

	fmt.Println("Load Balancer escuchando a Kafka por medio de gRPC")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}

		var tarea MensajeTarea
		if err := json.Unmarshal(msg.Value, &tarea); err == nil {
			go procesarTarea(tarea, writer)
		}
	}
}