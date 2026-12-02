from concurrent import futures
import os
import time
import random
import socket
import signal
import sys
import requests
import grpc
import numpy as np
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.model_selection import train_test_split
from sklearn.metrics import r2_score

import ml_pb2
import ml_pb2_grpc

from grpc_reflection.v1alpha import reflection
from grpc_health.v1 import health
from grpc_health.v1 import health_pb2
from grpc_health.v1 import health_pb2_grpc

from prometheus_client import Counter, Gauge, start_http_server
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

CONSUL_URL = "http://consul:8500/v1/agent/service"
SERVICE_NAME = "python-worker"
WORKER_GROUP = os.getenv("WORKER_NAME", "worker-c")
MODELO_TAG = "boosting"
HOSTNAME = socket.gethostname()
IP_ADDRESS = os.getenv("POD_IP", socket.gethostbyname(HOSTNAME))
PORT = 50051
METRICS_PORT = 8000

ENTRENAMIENTOS_TOTAL = Counter('worker_entrenamientos_total', 'Total de entrenamientos ejecutados', ['worker'])
ULTIMA_PRECISION = Gauge('worker_ultima_precision', 'Ultima precision calculada', ['worker'])

resource = Resource.create({"service.name": WORKER_GROUP})
provider = TracerProvider(resource=resource)
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint="http://jaeger:4318/v1/traces")))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer(__name__)

def generar_datos():
    rng = np.random.RandomState(42)
    X = rng.uniform(-3, 3, size=(400, 3))
    y = 3.0 * X[:, 0] - 2.5 * X[:, 1] + 1.5 * (X[:, 0] ** 2) + 3.5 * np.sin(2.5 * X[:, 2]) + 2.5 * (X[:, 1] > 0) + rng.normal(0, 0.5, 400)
    return train_test_split(X, y, test_size=0.25)

class MLWorkerServicer(ml_pb2_grpc.MLWorkerServicer):
    def Entrenar(self, request, context):
        metadata = dict(context.invocation_metadata())
        ctx = TraceContextTextMapPropagator().extract(carrier=metadata)

        with tracer.start_as_current_span("worker.entrenar_boosting", context=ctx) as span:
            X_train, X_test, y_train, y_test = generar_datos()
            lr = max(0.01, min(request.tasa_aprendizaje, 0.5))
            depth = max(1, min(int(request.profundidad), 6))
            n_est = random.choice([50, 75, 100, 125])
            modelo = GradientBoostingRegressor(learning_rate=lr, max_depth=depth, n_estimators=n_est)
            modelo.fit(X_train, y_train)
            pred = modelo.predict(X_test)
            precision = round(float(r2_score(y_test, pred)), 4)

            ENTRENAMIENTOS_TOTAL.labels(worker=WORKER_GROUP).inc()
            ULTIMA_PRECISION.labels(worker=WORKER_GROUP).set(precision)

            span.set_attribute("worker.id", HOSTNAME)
            span.set_attribute("ml.modelo", "Gradient Boosting")
            span.set_attribute("ml.learning_rate", lr)
            span.set_attribute("ml.max_depth", depth)
            span.set_attribute("ml.r2", precision)

            print(f"Boosting R2={precision}", flush=True)

            return ml_pb2.ResultadoResponse(
                precision_final=precision,
                worker_id=HOSTNAME
            )

def cargar_credenciales_mtls():
    with open("/etc/ssl/certs/grpc/ca.crt", "rb") as f:
        ca_cert = f.read()
    with open("/etc/ssl/certs/grpc/tls.crt", "rb") as f:
        server_cert = f.read()
    with open("/etc/ssl/certs/grpc/tls.key", "rb") as f:
        server_key = f.read()
    return grpc.ssl_server_credentials([(server_key, server_cert)], root_certificates=ca_cert, require_client_auth=True)

def registrar_en_consul():
    payload = {
        "ID": f"{SERVICE_NAME}-{HOSTNAME}",
        "Name": SERVICE_NAME,
        "Address": IP_ADDRESS,
        "Port": PORT,
        "Tags": [WORKER_GROUP, MODELO_TAG],
        "Check": {
            "HTTP": f"http://{IP_ADDRESS}:{METRICS_PORT}/metrics",
            "Interval": "10s",
            "Timeout": "5s",
            "DeregisterCriticalServiceAfter": "30s"
        }
    }
    while True:
        try:
            res = requests.put(f"{CONSUL_URL}/register", json=payload, timeout=5)
            if res.status_code == 200:
                print(f"Registrado {HOSTNAME}", flush=True)
                break
        except Exception:
            print("Esperando Consul", flush=True)
        time.sleep(2)

def borrar_de_consul(*args):
    try:
        requests.put(f"{CONSUL_URL}/deregister/{SERVICE_NAME}-{HOSTNAME}", timeout=5)
    except Exception:
        pass
    sys.exit(0)

def serve():
    start_http_server(METRICS_PORT)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ml_pb2_grpc.add_MLWorkerServicer_to_server(MLWorkerServicer(), server)

    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)

    SERVICE_NAMES = (
        ml_pb2.DESCRIPTOR.services_by_name['MLWorker'].full_name,
        health_pb2.DESCRIPTOR.services_by_name['Health'].full_name,
        reflection.SERVICE_NAME,
    )
    reflection.enable_server_reflection(SERVICE_NAMES, server)

    server.add_secure_port(f'[::]:{PORT}', cargar_credenciales_mtls())
    server.start()

    registrar_en_consul()
    signal.signal(signal.SIGTERM, borrar_de_consul)
    signal.signal(signal.SIGINT, borrar_de_consul)
    server.wait_for_termination()

if __name__ == '__main__':
    serve()
