#!/bin/bash
export MSYS_NO_PATHCONV=1

mkdir -p certs

openssl genrsa -out certs/ca.key 4096
openssl req -new -x509 -days 3650 -key certs/ca.key -out certs/ca.crt -subj "/CN=MyK8sCA"

openssl genrsa -out certs/server.key 2048
openssl req -new -key certs/server.key -out certs/server.csr -subj "/CN=worker-service"
cat <<EOF > certs/server.ext
subjectAltName=DNS:worker-service,DNS:worker-service.default.svc.cluster.local,DNS:worker-a,DNS:worker-b,DNS:worker-c,DNS:localhost,IP:127.0.0.1
EOF
openssl x509 -req -days 365 -in certs/server.csr \
  -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial -out certs/server.crt \
  -extfile certs/server.ext

openssl genrsa -out certs/client.key 2048
openssl req -new -key certs/client.key -out certs/client.csr -subj "/CN=load-balancer"
openssl x509 -req -days 365 -in certs/client.csr \
  -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial -out certs/client.crt

rm -f certs/*.csr certs/*.srl certs/*.ext
echo "Certificados listos"
