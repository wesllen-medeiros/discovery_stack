#!/bin/bash
#
# 🧹 Limpeza refinada de sessões antigas do VSCode Server
# Mata apenas processos com mais de 12 horas de execução
#

LIMITE_HORAS=2

echo "🔎 Procurando sessões VSCode Server mais antigas que ${LIMITE_HORAS}h..."

# Lista processos com PID, tempo de execução e comando
# etime tem formato: mm:ss, HH:MM:SS, DD-HH:MM:SS
ps -eo pid,etime,cmd | grep -E "vscode-server|code-server|\.vscode-server/bin" | grep -v grep | while read -r pid etime cmd; do
    # Converte etime para horas aproximadas
    if [[ "$etime" =~ ^([0-9]+)-([0-9]{2}):([0-9]{2}):([0-9]{2})$ ]]; then
        # Formato DD-HH:MM:SS
        dias=${BASH_REMATCH[1]}
        horas=${BASH_REMATCH[2]}
        total_horas=$(( dias*24 + horas ))
    elif [[ "$etime" =~ ^([0-9]{2}):([0-9]{2}):([0-9]{2})$ ]]; then
        # Formato HH:MM:SS
        horas=${BASH_REMATCH[1]}
        total_horas=$(( horas ))
    else
        # Se for só MM:SS, assume < 1h
        total_horas=0
    fi

    if (( total_horas >= LIMITE_HORAS )); then
        echo "❌ Matando PID=$pid (rodando há ${etime}) → $cmd"
        kill -9 "$pid"
    else
        echo "⏸ Mantendo PID=$pid (rodando há ${etime}) → $cmd"
    fi
done

echo "✔️ Limpeza concluída."
