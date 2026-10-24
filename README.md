# Sistema Distribuido de Optimización de Modelos de Machine Learning

Este proyecto implementa una arquitectura distribuida de microservicios en contenedores Docker para la simulación y optimización concurrente de hiperparámetros en modelos de Machine Learning. El sistema integra **API Gateway / Reverse Proxy con Nginx**, **colas de mensajería asíncrona con Apache Kafka**, **Service Discovery dinámico con HashiCorp Consul** y comunicación de alto rendimiento mediante **gRPC y Protocol Buffers (Protobuf)**.


---

## Arquitectura General del Sistema

El sistema opera en una red privada de contenedores dividida en capas claramente desacopladas:

1. **Capa de Entrada — Nginx (API Gateway, Reverse Proxy y Load Balancer):**
   - Corre en su propio contenedor independiente exponiendo el tráfico web principal.
   - Sirve directamente los archivos estáticos del **Frontend** (`index.html` / JS).
   - Actúa como **Reverse Proxy y Gateway** entre el frontend y el backend mediante la ruta `/api/`, aislando la red interna y evitando problemas de CORS.
   - Incluye un bloque `upstream` (`backend_go`) configurado como **Load Balancer** para distribuir tráfico horizontalmente hacia la capa de orquestación.

2. **Capa de Orquestación — Middleware (Go + Gin + PostgreSQL):**
   - Recibe las solicitudes desde Nginx (`POST /optimizar`) y registra los lotes de 9 tareas de entrenamiento en **PostgreSQL** (mediante GORM) con el estado `"Procesando"`.
   - Actúa como **Productor de Kafka**, publicando de forma asíncrona cada tarea en el tópico `tareas_entrenamiento`.
   - Ejecuta un **Consumidor de Kafka** en segundo plano escuchando el tópico `resultados_entrenamiento` para actualizar los registros a `"Completado"` en la base de datos conforme regresan los resultados.

3. **Capa de Mensajería Asíncrona — Apache Kafka (KRaft Mode):**
   - Ejecutado en su propio contenedor (`apache/kafka:latest` en el puerto `9092`) sin dependencia de ZooKeeper.
   - Desacopla completamente al Middleware del Load Balancer mediante dos tópicos dedicados con 3 particiones cada uno:
     - `tareas_entrenamiento`: Cola de salida para las órdenes de entrenamiento generadas por el orquestador.
     - `resultados_entrenamiento`: Cola de retorno con las métricas de precisión y el identificador del worker que procesó la tarea.

4. **Capa de Descubrimiento — HashiCorp Consul (Service Discovery Dinámico):**
   - Ejecutado en su propio contenedor independiente (Puerto `8500`).
   - Mantiene el registro en tiempo real de todos los workers de Python disponibles (`python-worker`).
   - Ejecuta **Health Checks** periódicos cada 10 segundos vía gRPC sobre cada worker para garantizar que el balanceador solo envíe tráfico a contenedores saludables (`passing`).

5. **Capa de Distribución y Transporte — Load Balancer Interno (Go) + gRPC / Protobuf:**
   - Consume las tareas encoladas en el tópico `tareas_entrenamiento` de **Apache Kafka**.
   - Consulta dinámicamente la API HTTP de Consul (`/v1/health/service/python-worker?passing=true`) para descubrir la dirección IP y puerto de los workers sanos en tiempo real.
   - Se comunica con los workers utilizando **gRPC y Protocol Buffers (`proto3`)** a través de HTTP/2, invocando el procedimiento remoto `Entrenar`, y publica la respuesta en el tópico `resultados_entrenamiento`.

6. **Capa de Cómputo — Workers de Procesamiento (Python + gRPC):**
   - Contenedores independientes que ejecutan un servidor gRPC en el puerto `50051`.
   - **Auto-registro y borrado:** Al iniciar (`startup`), cada worker se registra automáticamente en Consul; al recibir la señal de apagado (`SIGTERM`/`SIGINT`), se da de baja (`deregister`) limpiamente del catálogo de Consul.
   - Implementan el servicio `ml.MLWorker`, el servicio estándar de salud `grpc.health.v1.Health` y **Server Reflection** para auditoría con `grpcurl`.

---

## Detalle de Implementaciones (Segundo Parcial)

### Actividad 1: Nginx como Reverse Proxy / Gateway y Load Balancer Básico
- Se desplegó el contenedor `nginx_gateway` situado entre el frontend y el backend.
- Se configuró `nginx.conf` con un bloque `upstream backend_go` apuntando al servicio `middleware:8080` y una regla `location /api/` con `proxy_pass` para redirigir las peticiones del cliente de manera transparente.

### Actividad 2: Service Discovery Dinámico con Consul
- Se integró el contenedor oficial `hashicorp/consul:latest` con interfaz web habilitada en el puerto `8500`.
- **Registro y Borrado Dinámico:** Los workers utilizan la API `/v1/agent/service/register` al arrancar y `/v1/agent/service/deregister/<ID>` al detenerse.
- **Health Check:** Cada worker registra un chequeo de salud activo con intervalo de `10s` y timeout de `5s` para que Consul valide continuamente su disponibilidad.
- **Descubrimiento en el Load Balancer:** Se eliminaron las listas estáticas de IPs/nombres de host; ahora el balanceador resuelve los destinos en tiempo de ejecución consultando únicamente los nodos reportados como saludables por Consul.

### Actividad 3: Comunicación Backend con gRPC y Protocol Buffers
- Se definió el contrato estricto en el archivo `ml.proto` (`syntax = "proto3"`), especificando el servicio `MLWorker`, el método `Entrenar`, el mensaje de entrada `ParametrosRequest` (`tasa_aprendizaje`, `profundidad`) y el mensaje de respuesta `ResultadoResponse` (`precision_final`, `worker_id`).
- Los `Dockerfile` del Load Balancer (Go) y de los Workers (Python) compilan automáticamente el archivo `ml.proto` durante el `build` utilizando `protoc`, generando el código fuente tipado para ambos lenguajes.

### Actividad 4: Comunicación Asíncrona con Apache Kafka
- Se implementó un bus de eventos con **Apache Kafka** utilizando la librería `github.com/segmentio/kafka-go` en los servicios de Go.
- **Tópicos implementados:**
  1. `tareas_entrenamiento` (Productor: `middleware` | Consumidor: `load_balancer`, Grupo: `grupo-load-balancer`).
  2. `resultados_entrenamiento` (Productor: `load_balancer` | Consumidor: `middleware`, Grupo: `grupo-middleware`).
- Los servicios verifican e inicializan automáticamente ambos tópicos al arrancar, permitiendo que el endpoint `POST /optimizar` responda en ~25ms sin bloquear la interfaz del usuario.

---

## Pruebas de Verificación (`grpcurl` y Logs de Kafka)

### A. Verificación de Colas Asíncronas en Apache Kafka (Logs de Servicios)
Al iniciar el clúster y disparar una solicitud de optimización, los registros de `middleware` y `load_balancer` confirman la conexión a los tópicos de Kafka y el despacho por gRPC:

```text
load_balancer-1  | Esperando a que Kafka inicie
load_balancer-1  | Kafka listo en Load Balancer
load_balancer-1  | Load Balancer escuchando a Kafka por medio de gRPC
middleware-1     | Iniciando
middleware-1     | 2026/10/24 03:40:26 Conexión a PostgreSQL.
middleware-1     | Tabla lista.
middleware-1     | [GIN-debug] GET    /          --> monolito-go/controllers.VerDashboard (4 handlers)
middleware-1     | [GIN-debug] POST   /optimizar --> monolito-go/controllers.IniciarOptimizacion (4 handlers)
middleware-1     | [GIN-debug] Listening and serving HTTP on :8080
middleware-1     | Middleware escuchando a Kafka
middleware-1     | [GIN] 2026/10/24 - 03:40:44 | 200 |  25.45ms |      172.18.0.1 | POST     "/optimizar"
```

### B. Pruebas de Servicios gRPC con `grpcurl`
Con el servicio gRPC activo y exponiendo el puerto `50051`, se verificó la comunicación directa con los workers mediante `grpcurl` (utilizando la imagen oficial `fullstorydev/grpcurl`):

#### 1. Listar los servicios expuestos en el Worker (Server Reflection)
**Comando ejecutado:**
```bash
sudo docker run --rm --network host fullstorydev/grpcurl -plaintext localhost:50051 list
```
**Resultado obtenido:**
```text
Digest: sha256:085e183ca334eb4e81ca81ee12cbb2b2737505d1d77f5e33dabc5d066593d998
Status: Downloaded newer image for fullstorydev/grpcurl:latest
grpc.health.v1.Health
grpc.reflection.v1alpha.ServerReflection
ml.MLWorker
```

#### 2. Inspeccionar el contrato del servicio `ml.MLWorker`
**Comando ejecutado:**
```bash
sudo docker run --rm --network host fullstorydev/grpcurl -plaintext localhost:50051 describe ml.MLWorker
```
**Resultado obtenido:**
```text
ml.MLWorker is a service:
service MLWorker {
  rpc Entrenar ( .ml.ParametrosRequest ) returns ( .ml.ResultadoResponse );
}
```

#### 3. Invocar el método remoto `Entrenar` enviando hiperparámetros
**Comando ejecutado:**
```bash
sudo docker run --rm --network host fullstorydev/grpcurl -plaintext -d '{"tasa_aprendizaje": 0.05, "profundidad": 8}' localhost:50051 ml.MLWorker/Entrenar
```
**Resultado obtenido:**
```json
{
  "precision_final": 0.7,
  "worker_id": "4f36f7161057"
}
```

---

## Requisitos e Instrucciones de Despliegue

El proyecto cuenta con el script `setup.sh`, el cual verifica si `Docker` y `Docker Compose` están instalados en el sistema Linux; en caso de no encontrarlos, los descarga e instala automáticamente antes de construir y levantar toda la infraestructura.

1. Clonar el repositorio y entrar al directorio del proyecto.
2. Otorgar permisos de ejecución al script de automatización:
   ```bash
   chmod +x setup.sh
   ```
3. Ejecutar el script con privilegios de administrador:
   ```bash
   sudo bash setup.sh
   ```

### Enlaces de Acceso y Monitoreo Local
- **Dashboard Principal (Nginx Gateway + Frontend):** `http://localhost`
- **Panel de Control de Consul (Service Discovery & Health Checks):** `http://localhost:8500`
- **Broker de Apache Kafka:** `localhost:9092`
- **Endpoint gRPC para pruebas directas (`grpcurl`):** `localhost:50051`

---

## Stack Tecnológico
- **Gateway y Proxy Inverso:** Nginx
- **Mensajería Asíncrona:** Apache Kafka (KRaft) & `segmentio/kafka-go`
- **Service Discovery:** HashiCorp Consul
- **Comunicación RPC:** gRPC & Protocol Buffers (`proto3`)
- **Orquestación y Balanceo Interno:** Go (Golang), Gin Framework, GORM, Goroutines
- **Workers de Machine Learning:** Python 3.9, `grpcio`, `grpcio-reflection`, `grpcio-health-checking`
- **Base de Datos:** PostgreSQL
- **Contenerización y Automatización:** Docker, Docker Compose, Bash Scripting