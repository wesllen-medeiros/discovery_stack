#!/bin/bash
#192.168.1.79:9876
# Variáveis de configuração
VPN_CONFIG_FILE="maxipas_novo.ovpn"  # Substitua pelo caminho real para o arquivo de configuração do OpenVPN
USERNAME="victordsg"
PASSWORD="Max!@13!@##"

# Criação do arquivo temporário com o nome de usuário e senha
TMP_FILE=$(mktemp)
echo -e "$USERNAME\n$PASSWORD" > "$TMP_FILE"

# Comandos para conectar ao OpenVPN
echo "Conectando ao OpenVPN..."
sudo openvpn --config "$VPN_CONFIG_FILE" --auth-user-pass "$TMP_FILE" --data-ciphers 'AES-256-CBC'

# Remoção do arquivo temporário
rm "$TMP_FILE"
