#!/bin/bash

# Detecta se existe docker-compose (v1) ou docker compose (v2)
if command -v docker-compose >/dev/null 2>&1; then
    DOCKER_COMPOSE="docker-compose"
elif docker compose version >/dev/null 2>&1; then
    DOCKER_COMPOSE="docker compose"
else
    echo "Docker Compose não está instalado!"
    exit 1
fi

$DOCKER_COMPOSE -f /opt/discovery_stack/pj_airflow_compose.yml down
$DOCKER_COMPOSE -f /opt/discovery_stack/pj_openvpn_compose.yml down
$DOCKER_COMPOSE -f /opt/discovery_stack/pj_openvpn_compose.yml up -d
$DOCKER_COMPOSE -f /opt/discovery_stack/pj_airflow_compose.yml up -d