package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"time"

	pb "load_balancer/pb" // <-- AJUSTA "load_balancer" AL NOMBRE DE TU MÓDULO EN go.mod
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type ConsulService struct {
	Service struct {
		Address string `json:"Address"`
		Port    int    `json:"Port"`
	} `json:"Service"`
}

type PeticionEntrenar struct {
	TasaAprendizaje float64 `json:"tasa_aprendizaje"`
	Profundidad     int32   `json:"profundidad"`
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
	return fmt.Sprintf("%s:%d", nodo.Service.Address, nodo.Service.Port)
}

func handlerBalanceador(w http.ResponseWriter, r *http.Request) {
	workerAddr := getHealthyWorker()
	if workerAddr == "" {
		http.Error(w, "No hay workers gRPC disponibles en Consul", http.StatusServiceUnavailable)
		return
	}

	var reqData PeticionEntrenar
	if err := json.NewDecoder(r.Body).Decode(&reqData); err != nil {
		http.Error(w, "JSON inválido", http.StatusBadRequest)
		return
	}

	conn, err := grpc.Dial(workerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		http.Error(w, "Error conectando por gRPC al worker", http.StatusInternalServerError)
		return
	}
	defer conn.Close()

	client := pb.NewMLWorkerClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	grpcResp, err := client.Entrenar(ctx, &pb.ParametrosRequest{
		TasaAprendizaje: reqData.TasaAprendizaje,
		Profundidad:     reqData.Profundidad,
	})
	if err != nil {
		http.Error(w, "Fallo en el entrenamiento gRPC: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"precision_final": grpcResp.PrecisionFinal,
		"worker_id":       grpcResp.WorkerId,
	})
}

func main() {
	http.HandleFunc("/entrenar", handlerBalanceador)
	fmt.Println("Load Balancer (HTTP -> gRPC) con Consul escuchando en 9000...")
	http.ListenAndServe(":9000", nil)
}