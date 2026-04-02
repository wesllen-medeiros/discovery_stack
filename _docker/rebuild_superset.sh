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

$DOCKER_COMPOSE -f /opt/discovery_stack/pj_superset_compose_412.yml down

docker image rm discovery_superset_412

docker build -f df_superset_412 -t discovery_superset_412 .

$DOCKER_COMPOSE -f /opt/discovery_stack/pj_superset_compose_412.yml up -d

$DOCKER_COMPOSE -f /opt/discovery_stack/pj_nginx_compose.yml restart