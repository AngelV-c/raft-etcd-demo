#!/bin/sh
# Experimento: derruba o líder N vezes (queda abrupta) e mede a recuperação.
# Uso (Linux/macOS, na raiz do projeto):  sh experimentos/queda_lider.sh 5
RODADAS="${1:-5}"
ESPERA="${2:-8}"

i=1
while [ "$i" -le "$RODADAS" ]; do
    LIDER=$(docker compose exec -T cliente python cliente.py lider | tr -d '\r')
    echo "Rodada $i de $RODADAS: derrubando o lider $LIDER (docker kill)"
    docker kill "$LIDER" > /dev/null
    sleep "$ESPERA"
    docker start "$LIDER" > /dev/null
    sleep "$ESPERA"
    i=$((i + 1))
done
docker compose exec -T cliente python cliente.py relatorio
