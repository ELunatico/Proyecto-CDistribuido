package main

import (
	"context"
	"fmt"
	"log"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"monolito-go/config"
	"monolito-go/controllers"
	"monolito-go/models"
	"monolito-go/routes"
)

func initTracer() {
	exporter, err := otlptracehttp.New(context.Background(),
		otlptracehttp.WithEndpoint("jaeger:4318"),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		log.Println("Error Jaeger:", err)
		return
	}
	res := resource.NewWithAttributes("", attribute.String("service.name", "middleware"))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
}

func main() {
	initTracer()

	config.ConectarBaseDeDatos()

	err := config.DB.AutoMigrate(&models.Hiperparametro{})
	if err != nil {
		fmt.Println("Error migrando BD:", err)
	}

	go controllers.IniciarKafka()

	router := routes.ConfigurarRutas()

	err = router.Run(":8080")
	if err != nil {
		fmt.Println("Error servidor:", err)
	}
}
