# Experimento: derruba o líder N vezes (queda abrupta) e mede a recuperação.
# Uso (PowerShell, na raiz do projeto):  .\experimentos\queda_lider.ps1 -Rodadas 5
param([int]$Rodadas = 5, [int]$Espera = 8)

for ($i = 1; $i -le $Rodadas; $i++) {
    $lider = (docker compose exec -T cliente python cliente.py lider).Trim()
    Write-Host "Rodada $i de ${Rodadas}: derrubando o lider $lider (docker kill)"
    docker kill $lider | Out-Null
    Start-Sleep -Seconds $Espera
    docker start $lider | Out-Null
    Start-Sleep -Seconds $Espera
}
docker compose exec -T cliente python cliente.py relatorio
