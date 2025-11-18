#!/bin/bash

# Bash script to update token files from .env
ENV_FILE=".env"
CONFIG_FILE="config/config.json"
ADMIN_TOKEN_FILE="admin-token.json"

# Read ADMIN_TOKEN from .env
TOKEN=$(grep '^ADMIN_TOKEN=' "$ENV_FILE" | cut -d'=' -f2- | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')

# Update admin-token.json
cat > "$ADMIN_TOKEN_FILE" << EOF
{
    "token": "$TOKEN",
    "name": "_admin"
}
EOF

# Update config/config.json
cat > "$CONFIG_FILE" << EOF
{
    "DEFAULT_INFLUX_SERVER": "http://influxdb3-core:8181",
    "DEFAULT_INFLUX_DATABASE": "test",
    "DEFAULT_API_TOKEN": "$TOKEN",
    "DEFAULT_SERVER_NAME": "Local InfluxDB 3"
}
EOF

echo "Token files updated from .env"