Write-Host "App: http://localhost:8080"
Write-Host "Consul: http://localhost:8500"
Write-Host "Prometheus: http://localhost:9090"
Write-Host "Jaeger: http://localhost:16686"
Write-Host "Grafana: http://localhost:3000"

$jobs = @(
    Start-Job { kubectl port-forward svc/nginx-gateway 8080:80 }
    Start-Job { kubectl port-forward svc/consul 8500:8500 }
    Start-Job { kubectl port-forward svc/prometheus 9090:9090 }
    Start-Job { kubectl port-forward svc/jaeger 16686:16686 }
    Start-Job { kubectl port-forward svc/grafana 3000:3000 }
)

try {
    Wait-Job -Job $jobs
} finally {
    Stop-Job -Job $jobs -ErrorAction SilentlyContinue
    Remove-Job -Job $jobs -Force -ErrorAction SilentlyContinue
}
