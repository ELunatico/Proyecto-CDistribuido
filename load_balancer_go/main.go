package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"time"

	pb "load_balancer/pb"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

type ConsulService struct {
	Service struct {
		Address string `json:"Address"`
		Port    int    `json:"Port"`
	} `json:"Service"`
}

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
	tareasProcesadas = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "lb_tareas_procesadas_total",
		Help: "Total de tareas procesadas por el load balancer",
	})
	tareasErrores = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "lb_errores_total",
		Help: "Total de errores en el load balancer",
	})
	tlsCreds credentials.TransportCredentials
)

func init() {
	prometheus.MustRegister(tareasProcesadas, tareasErrores)
}

func initTracer() {
	exporter, err := otlptracehttp.New(context.Background(),
		otlptracehttp.WithEndpoint("jaeger:4318"),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		log.Println("Error Jaeger:", err)
		return
	}
	res := resource.NewWithAttributes("", attribute.String("service.name", "load-balancer"))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
}

func loadClientTLSCredentials() (credentials.TransportCredentials, error) {
	pemServerCA, err := os.ReadFile("/etc/ssl/certs/grpc/ca.crt")
	if err != nil {
		return nil, err
	}
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(pemServerCA) {
		return nil, fmt.Errorf("failed to add server CA certificate")
	}

	clientCert, err := tls.LoadX509KeyPair("/etc/ssl/certs/grpc/tls.crt", "/etc/ssl/certs/grpc/tls.key")
	if err != nil {
		return nil, err
	}

	config := &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      certPool,
		ServerName:   "worker-service",
		MinVersion:   tls.VersionTLS13,
	}

	return credentials.NewTLS(config), nil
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
			log.Println("Kafka listo")
			break
		}
		log.Println("Esperando Kafka")
		time.Sleep(3 * time.Second)
	}
}

func getHealthyWorker(modelo string) string {
	url := "http://consul:8500/v1/health/service/python-worker?passing=true"
	if modelo != "" {
		url += "&tag=" + modelo
	}
	resp, err := http.Get(url)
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
	carrier := propagation.MapCarrier{}
	if tarea.TraceParent != "" {
		carrier["traceparent"] = tarea.TraceParent
	}
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)
	ctx, span := otel.Tracer("load-balancer").Start(ctx, "load_balancer.procesar_tarea")
	defer span.End()

	span.SetAttributes(
		attribute.Int("tarea.id", int(tarea.TareaID)),
		attribute.String("ml.modelo", tarea.Modelo),
	)

	workerAddr := getHealthyWorker(tarea.Modelo)
	res := MensajeResultado{TareaID: tarea.TareaID, Estado: "Completado"}

	if workerAddr == "" {
		res.Estado = "Error: Sin workers en Consul"
		tareasErrores.Inc()
		log.Printf("Sin workers para tarea %d", tarea.TareaID)
	} else {
		span.SetAttributes(attribute.String("worker.addr", workerAddr))
		conn, err := grpc.Dial(workerAddr, grpc.WithTransportCredentials(tlsCreds))
		if err != nil {
			res.Estado = "Error de conexión gRPC mTLS"
			tareasErrores.Inc()
			log.Printf("Error dial %s: %v", workerAddr, err)
		} else {
			defer conn.Close()
			client := pb.NewMLWorkerClient(conn)

			outCarrier := propagation.MapCarrier{}
			otel.GetTextMapPropagator().Inject(ctx, outCarrier)
			md := metadata.New(map[string]string(outCarrier))

			grpcCtx, cancel := context.WithTimeout(metadata.NewOutgoingContext(ctx, md), 15*time.Second)
			defer cancel()

			grpcResp, err := client.Entrenar(grpcCtx, &pb.ParametrosRequest{
				TasaAprendizaje: tarea.TasaAprendizaje,
				Profundidad:     tarea.Profundidad,
			})
			if err != nil {
				res.Estado = "Error en entrenamiento gRPC"
				tareasErrores.Inc()
				log.Printf("Error gRPC tarea %d: %v", tarea.TareaID, err)
			} else {
				res.PrecisionFinal = grpcResp.PrecisionFinal
				res.WorkerID = grpcResp.WorkerId
				tareasProcesadas.Inc()
				log.Printf("Tarea %d -> %s (%.2f)", tarea.TareaID, res.WorkerID, res.PrecisionFinal)
			}
		}
	}

	bytesRes, _ := json.Marshal(res)
	_ = writer.WriteMessages(context.Background(), kafka.Message{
		Value: bytesRes,
	})
}

func main() {
	initTracer()

	var err error
	tlsCreds, err = loadClientTLSCredentials()
	if err != nil {
		log.Fatalf("Error mTLS: %v", err)
	}

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		_ = http.ListenAndServe(":9000", nil)
	}()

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

	log.Println("Load balancer iniciado")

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
