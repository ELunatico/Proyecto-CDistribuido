from concurrent import futures
import time
import random
import socket
import signal
import sys
import requests
import grpc

import ml_pb2
import ml_pb2_grpc

from grpc_reflection.v1alpha import reflection
from grpc_health.v1 import health
from grpc_health.v1 import health_pb2
from grpc_health.v1 import health_pb2_grpc

CONSUL_URL = "http://consul:8500/v1/agent/service"
SERVICE_NAME = "python-worker"
HOSTNAME = socket.gethostname()
IP_ADDRESS = socket.gethostbyname(HOSTNAME)
PORT = 50051

class MLWorkerServicer(ml_pb2_grpc.MLWorkerServicer):
    def Entrenar(self, request, context):
        time.sleep(2)
        precision_inventada = round(random.uniform(0.7, 0.99), 2)
        return ml_pb2.ResultadoResponse(
            precision_final=precision_inventada,
            worker_id=HOSTNAME
        )

def registrar_en_consul():
    payload = {
        "ID": f"{SERVICE_NAME}-{HOSTNAME}",
        "Name": SERVICE_NAME,
        "Address": IP_ADDRESS,
        "Port": PORT,
        "Check": {
            "GRPC": f"{IP_ADDRESS}:{PORT}",
            "GRPCUseTLS": False,
            "Interval": "10s",
            "Timeout": "5s"
        }
    }
    try:
        requests.put(f"{CONSUL_URL}/register", json=payload)
        print(f"Worker {HOSTNAME} registrado en Consul (gRPC puerto {PORT})")
    except Exception as e:
        print("Error registrando en Consul:", e)

def borrar_de_consul(*args):
    try:
        requests.put(f"{CONSUL_URL}/deregister/{SERVICE_NAME}-{HOSTNAME}")
        print("Borrado de Consul exitosamente")
    except Exception:
        pass
    sys.exit(0)

def serve():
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

    server.add_insecure_port(f'[::]:{PORT}')
    server.start()
    
    registrar_en_consul()
    signal.signal(signal.SIGTERM, borrar_de_consul)
    signal.signal(signal.SIGINT, borrar_de_consul)
    
    server.wait_for_termination()

if __name__ == '__main__':
    serve()