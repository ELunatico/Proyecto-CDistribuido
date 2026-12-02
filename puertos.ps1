Write-Host "App: http://localhost:8080"
Write-Host "Consul: http://localhost:8500"
Write-Host "Prometheus: http://localhost:9090"
Write-Host "Jaeger: http://localhost:16686"
Write-Host "Grafana: http://localhost:3000"

$procs = @(
    Start-Process kubectl -ArgumentList "port-forward", "--address", "127.0.0.1", "svc/nginx-gateway", "8080:80" -NoNewWindow -PassThru
    Start-Process kubectl -ArgumentList "port-forward", "--address", "127.0.0.1", "svc/consul", "8500:8500" -NoNewWindow -PassThru
    Start-Process kubectl -ArgumentList "port-forward", "--address", "127.0.0.1", "svc/prometheus", "9090:9090" -NoNewWindow -PassThru
    Start-Process kubectl -ArgumentList "port-forward", "--address", "127.0.0.1", "svc/jaeger", "16686:16686" -NoNewWindow -PassThru
    Start-Process kubectl -ArgumentList "port-forward", "--address", "127.0.0.1", "svc/grafana", "3000:3000" -NoNewWindow -PassThru
)

try {
    Wait-Process -Id ($procs | ForEach-Object { $_.Id })
} finally {
    foreach ($p in $procs) {
        if (-not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
}
