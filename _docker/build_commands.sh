#!/bin/bash

# Build the Docker image for Discovery Analytics Airflow
docker build -f df_airflow -t discovery_airflow .
docker build -f df_airflow_20251027 -t discovery_airflow_20251027 .
docker build -f df_redis -t discovery_redis .
docker build -f df_postgres -t discovery_postgres .
docker build -f df_clickhouse -t discovery_clickhouse .
docker build -f df_superset_412 -t discovery_superset_412 .
docker build -f df_nginx -t discovery_nginx .
docker build -f df_openvpn -t discovery_openvpn .
docker build -f df_superset_412_sicredi -t discovery_superset_412_sicredi .
