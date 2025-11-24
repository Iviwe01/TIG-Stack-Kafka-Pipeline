# PowerShell script to update token files from .env

$ENV_FILE = ".env"
$CONFIG_FILE = "config/config.json"
$ADMIN_TOKEN_FILE = "admin-token.json"

# Read ADMIN_TOKEN from .env
$TOKEN = (Get-Content $ENV_FILE | Where-Object { $_ -match '^ADMIN_TOKEN=' }) -replace '^ADMIN_TOKEN=', '' | ForEach-Object { $_.Trim() }

# Update admin-token.json
$adminTokenJson = @{
    token = $TOKEN
    name = "_admin"
} | ConvertTo-Json

Set-Content -Path $ADMIN_TOKEN_FILE -Value $adminTokenJson

# Update config/config.json
$configJson = @{
    DEFAULT_INFLUX_SERVER = "http://influxdb3-core:8181"
    DEFAULT_INFLUX_DATABASE = "test"
    DEFAULT_API_TOKEN = $TOKEN
    DEFAULT_SERVER_NAME = "Local InfluxDB 3"
} | ConvertTo-Json

Set-Content -Path $CONFIG_FILE -Value $configJson

Write-Host "Token files updated from .env"
