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

## Entrega Final (Kubernetes / Minikube, ML Real, mTLS y Observabilidad)

El sistema fue migrado a un clúster local de **Kubernetes con Minikube** compactado en solo 2 manifiestos (`k8s/sistema.yaml` y `k8s/observabilidad.yaml`):

- **Réplicas (ReplicaSets):** `middleware` (3), `load-balancer` (3), `worker-a` (3), `worker-b` (3) y `worker-c` (3).
- **Modelos de Machine Learning reales (`scikit-learn`):**
  - `worker-a` (tag Consul `lineal`): **Regresión Lineal (Ridge)** (`R² ≈ 0.60 – 0.61`).
  - `worker-b` (tag Consul `polinomial`): **Regresión Polinomial** grados 2–4 (`R² ≈ 0.87 – 0.88`).
  - `worker-c` (tag Consul `boosting`): **Gradient Boosting** (`R² ≈ 0.85 – 0.95`).
- **Comunicación segura vía mTLS:** Certificados X.509 generados con `certs.sh` (`MyK8sCA`, `server.crt`, `client.crt`) y montados mediante Kubernetes Secrets (`grpc-server-secret` y `grpc-client-secret`) en `/etc/ssl/certs/grpc`. El canal gRPC entre `load-balancer` y los workers exige autenticación mutua (TLS 1.3).
- **Service Discovery:** HashiCorp Consul mantiene registrados dinámicamente los 9 pods de workers (`python-worker`) filtrados por etiqueta de modelo (`?passing=true&tag=<modelo>`).
- **3 Pilares de Observabilidad:**
  - **Métricas:** **Prometheus** recolectando `/metrics` en los 15 pods de aplicación (`http://localhost:9090`).
  - **Trazas:** **Jaeger** con OpenTelemetry OTLP (`http://localhost:16686`), propagando `traceparent` entre `middleware` → Kafka → `load-balancer` → gRPC mTLS → workers.
  - **Logs:** **Promtail** (DaemonSet) + **Loki** + **Grafana** (`http://localhost:3000`, en `Explore → Loki`).

### Despliegue rápido en Windows (Minikube)

1. Iniciar Docker Desktop y levantar Minikube:
   ```powershell
   minikube start --driver=docker --cpus=4 --memory=4096
   ```
2. Generar certificados mTLS, construir/cargar imágenes y aplicar manifiestos:
   ```powershell
   .\deploy.ps1
   ```
3. Verificar que todos los Deployments y ReplicaSets estén arriba (`3/3`):
   ```powershell
   kubectl get deployments,replicasets,pods
   ```
4. Abrir las interfaces web en `localhost`:
   ```powershell
   .\puertos.ps1
   ```

### Despliegue en Linux (Minikube)

1. Iniciar Minikube con el driver de Docker:
   ```bash
   minikube start --driver=docker --cpus=4 --memory=4096
   ```
2. Generar los certificados mTLS:
   ```bash
   chmod +x certs.sh
   bash certs.sh
   ```
3. Construir y cargar las imágenes en Minikube:
   ```bash
   docker build -t middleware:latest ./middleware_go && minikube image load middleware:latest
   docker build -t load-balancer:latest ./load_balancer_go && minikube image load load-balancer:latest
   docker build -t worker-a:latest ./worker_a && minikube image load worker-a:latest
   docker build -t worker-b:latest ./worker_b && minikube image load worker-b:latest
   docker build -t worker-c:latest ./worker_c && minikube image load worker-c:latest
   ```
4. Crear los Secrets mTLS y ConfigMaps, y aplicar los manifiestos de Kubernetes:
   ```bash
   kubectl create secret generic grpc-server-secret \
     --from-file=tls.crt=certs/server.crt --from-file=tls.key=certs/server.key --from-file=ca.crt=certs/ca.crt \
     --dry-run=client -o yaml | kubectl apply -f -

   kubectl create secret generic grpc-client-secret \
     --from-file=tls.crt=certs/client.crt --from-file=tls.key=certs/client.key --from-file=ca.crt=certs/ca.crt \
     --dry-run=client -o yaml | kubectl apply -f -

   kubectl create configmap nginx-config --from-file=nginx.conf=nginx.conf --dry-run=client -o yaml | kubectl apply -f -
   kubectl create configmap frontend-html --from-file=index.html=frontend/index.html --dry-run=client -o yaml | kubectl apply -f -

   kubectl apply -f k8s/sistema.yaml
   kubectl apply -f k8s/observabilidad.yaml
   ```
5. Verificar réplicas y abrir los port-forwards locales:
   ```bash
   kubectl get deployments,replicasets,pods
   kubectl port-forward svc/nginx-gateway 8080:80 &
   kubectl port-forward svc/consul 8500:8500 &
   kubectl port-forward svc/prometheus 9090:9090 &
   kubectl port-forward svc/jaeger 16686:16686 &
   kubectl port-forward svc/grafana 3000:3000 &
   ```

---

## Requisitos e Instrucciones de Despliegue (Docker Compose)

Si deseas levantarlo con Docker Compose en Linux o Windows, genera primero los certificados mTLS (`bash certs.sh`) y después levanta los contenedores:

```bash
bash certs.sh
docker compose up -d --build
```

En Linux también puedes usar el script `setup.sh` (instala Docker si falta):

```bash
chmod +x certs.sh setup.sh
bash certs.sh
sudo bash setup.sh
```

### Enlaces de Acceso y Monitoreo Local
- **Dashboard Principal (Nginx Gateway + Frontend):** `http://localhost:8080` *(Minikube vía `puertos.ps1` / `port-forward`)* o `http://localhost` *(Docker Compose)*
- **API del Middleware (vía Gateway):** `http://localhost:8080/api/` *(Minikube)* o `http://localhost/api/` *(Docker Compose)*
- **Panel de Control de HashiCorp Consul (Service Discovery & Health Checks):** `http://localhost:8500`
- **Prometheus (Métricas del sistema):** `http://localhost:9090` (targets en `http://localhost:9090/targets`)
- **Jaeger UI (Trazas distribuidas OpenTelemetry):** `http://localhost:16686`
- **Grafana (Logs centralizados en `Explore → Loki`, métricas y trazas):** `http://localhost:3000`
- **Métricas directas por microservicio:** `/metrics` en `middleware:8080`, `load-balancer:9000` y `worker-a/b/c:8000` *(en Docker Compose accesibles en `http://localhost:8080/metrics` y `http://localhost:9000/metrics`)*
- **Broker de Apache Kafka:** `localhost:9092`
- **Endpoint gRPC mTLS (Worker A):** `localhost:50051`
- **Base de Datos PostgreSQL (`churn_db`):** `localhost:5432`

---

## Stack Tecnológico
- **Orquestación de Contenedores:** Kubernetes (Minikube), Docker y Docker Compose
- **Seguridad:** mTLS (TLS 1.3) con OpenSSL y Kubernetes Secrets
- **Observabilidad (3 Pilares):** Prometheus (métricas), Jaeger + OpenTelemetry (trazas), Promtail + Loki + Grafana (logs)
- **Gateway y Proxy Inverso:** Nginx
- **Mensajería Asíncrona:** Apache Kafka (KRaft) & `segmentio/kafka-go`
- **Service Discovery:** HashiCorp Consul (ruteo dinámico por tags)
- **Comunicación RPC:** gRPC & Protocol Buffers (`proto3`)
- **Orquestación y Balanceo Interno:** Go (Golang), Gin Framework, GORM, Goroutines
- **Workers de Machine Learning:** Python 3.9, `scikit-learn`, `numpy`, `grpcio`, `grpcio-reflection`, `grpcio-health-checking`
- **Base de Datos:** PostgreSQL
- **Automatización:** PowerShell & Bash Scripting