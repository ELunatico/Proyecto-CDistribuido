$ErrorActionPreference = "Stop"

$minikube = "minikube"
if (-not (Get-Command minikube -ErrorAction SilentlyContinue)) {
    $minikube = "$env:LOCALAPPDATA\Programs\minikube\minikube.exe"
}

Write-Host "Generando certificados"
& "C:\Program Files\Git\bin\bash.exe" certs.sh

Write-Host "Construyendo imagenes"
foreach ($img in @(
    @("middleware:latest", "./middleware_go"),
    @("load-balancer:latest", "./load_balancer_go"),
    @("worker-a:latest", "./worker_a"),
    @("worker-b:latest", "./worker_b"),
    @("worker-c:latest", "./worker_c")
)) {
    docker build -t $img[0] $img[1]
    & $minikube image load $img[0]
}

Write-Host "Creando secrets"
kubectl create secret generic grpc-server-secret --from-file=tls.crt=certs/server.crt --from-file=tls.key=certs/server.key --from-file=ca.crt=certs/ca.crt --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic grpc-client-secret --from-file=tls.crt=certs/client.crt --from-file=tls.key=certs/client.key --from-file=ca.crt=certs/ca.crt --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap nginx-config --from-file=nginx.conf=nginx.conf --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap frontend-html --from-file=index.html=frontend/index.html --dry-run=client -o yaml | kubectl apply -f -

Write-Host "Desplegando en kubernetes"
kubectl apply -f k8s/sistema.yaml
kubectl apply -f k8s/observabilidad.yaml
kubectl rollout restart deployment db-postgres middleware load-balancer worker-a worker-b worker-c nginx-gateway

Write-Host "Listo"
