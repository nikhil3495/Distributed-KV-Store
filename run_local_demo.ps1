# Set path to Go bin and local binary
$env:PATH = "C:\Users\nikhil\AppData\Local\Microsoft\WinGet\Packages\Google.Protobuf_Microsoft.Winget.Source_8wekyb3d8bbwe\bin;C:\Users\nikhil\go\bin;c:\Users\nikhil\Desktop\Distributed Key value store\go-sdk\go\bin;" + $env:PATH

# Clean up old data and processes
Remove-Item -Recurse -Force data -ErrorAction SilentlyContinue
Get-Process -Name distributed-kv -ErrorAction SilentlyContinue | Stop-Process -Force

Write-Host "Starting Node 1..." -ForegroundColor Green
$p1 = Start-Process -FilePath ".\distributed-kv.exe" -ArgumentList "-id node-1 -addr 127.0.0.1:50051 -peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053 -metrics-port 2112" -NoNewWindow -PassThru

Write-Host "Starting Node 2..." -ForegroundColor Green
$p2 = Start-Process -FilePath ".\distributed-kv.exe" -ArgumentList "-id node-2 -addr 127.0.0.1:50052 -peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053 -metrics-port 2113" -NoNewWindow -PassThru

Write-Host "Starting Node 3..." -ForegroundColor Green
$p3 = Start-Process -FilePath ".\distributed-kv.exe" -ArgumentList "-id node-3 -addr 127.0.0.1:50053 -peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053 -metrics-port 2114" -NoNewWindow -PassThru

Write-Host "Waiting 3 seconds for leader election to complete..." -ForegroundColor Yellow
Start-Sleep -Seconds 3

Write-Host "`n--- Client Write (PUT) ---" -ForegroundColor Blue
.\kv-client.exe -op put -key google -val campus

Write-Host "`n--- Client Read (GET) ---" -ForegroundColor Blue
.\kv-client.exe -op get -key google

Write-Host "`n--- Running Performance Benchmark (500 ops) ---" -ForegroundColor Blue
.\kv-benchmark.exe -addr 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053 -concurrency 20 -ops 500 -read-ratio 0.5

Write-Host "`nShutting down cluster..." -ForegroundColor Red
$p1 | Stop-Process -Force
$p2 | Stop-Process -Force
$p3 | Stop-Process -Force
Write-Host "Cluster stopped successfully." -ForegroundColor Green
