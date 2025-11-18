[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/vhbuJD49)
# TIG Stack with InfluxDB 3, Telegraf, Grafana, and Explorer

This project sets up a TIG (Telegraf, InfluxDB, Grafana) stack using Docker Compose, including the InfluxDB 3 Explorer for querying and managing data.

## Services

- **InfluxDB 3 Core**: Time-series database with preconfigured admin token.
- **Telegraf**: Collects system metrics and sends them to InfluxDB.
- **Grafana**: Visualization dashboard.
- **InfluxDB 3 Explorer**: Web UI for querying and managing InfluxDB.
- **Socket Proxy**: Provides safe Docker socket access for Telegraf.

## Data

The `socketserver/data/` directory contains sample data from the MovieLens 25M dataset (ml-25m), which includes movie ratings, tags, and metadata. The full dataset is available from the GroupLens research group at https://grouplens.org/datasets/movielens/25m/ or from previous lab materials.

## Setup

1. Ensure Docker and Docker Compose are installed.
2. Clone or download this repository.
3. Copy `.env.example` to `.env` and set your `ADMIN_TOKEN` (InfluxDB API tokens must start with 'apiv3_').
4. Run `update-tokens.sh` to generate token files.
5. Start the stack: `docker compose up -d`

## Access

- InfluxDB API: http://localhost:8181
- Grafana: http://localhost:3000
- InfluxDB Explorer: http://localhost:8888 (auto-connected with token)

### Grafana defaults

- Login: `admin` / `admin`
- Grafana prompts you to pick a new password on first login. Update it immediately and store it securely if you plan to keep Grafana exposed.

### Explorer defaults

Explorer picks up its default server configuration from environment variables, not from `config/config.json`. The Docker Compose file sets:

- `DEFAULT_API_TOKEN` (mirrors `ADMIN_TOKEN`)
- `DEFAULT_INFLUX_SERVER` (`http://influxdb3-core:8181` inside the Docker network)
- `DEFAULT_INFLUX_DATABASE` (`telegraf` by default)
- `DEFAULT_SERVER_NAME` (label shown in the Explorer UI)

Update these values in `compose.yaml` (or override them via your own env file) if you need Explorer to point to a different database, server URL, or token.

## Token Management

The admin token is stored in `.env` as `ADMIN_TOKEN`. To update:
1. Change the value in `.env`.
2. Run the update script.
3. Restart services: `docker compose restart`

### Token helper scripts

- `update-tokens.sh` / `update-tokens.ps1` copies the admin token into `admin-token.json` (used by InfluxDB at startup) and refreshes the Explorer default token file.
- Rerun the script any time you rotate `ADMIN_TOKEN` so the on-disk JSON stays in sync before restarting the stack.
- Both scripts are idempotent; you can execute them safely as part of your regular deployment workflow.

## Security

- `.env`, `admin-token.json`, and `config/config.json` are excluded from version control.
- Example files (`.env.example`, `admin-token.json.example`, `telegraf.env.example`, `config/config.json.example`) are included for reference.
- Use strong, unique tokens.
- Do not commit sensitive files.

## Troubleshooting

- Check logs: `docker compose logs <service>`
- Health checks ensure services are ready before dependents start.