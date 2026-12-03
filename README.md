# Consenso distribuído com Raft: cluster etcd de 3 nós

Trabalhos 5 e 6 de Sistemas Distribuídos (2026). Implementação prática do tema
**consenso distribuído (Raft)**: três nós etcd em contêineres formam um cluster,
um cliente grava continuamente e mede o que acontece quando nós caem ou ficam
isolados da rede.

## O que o projeto mostra

| Situação | Comportamento observado |
| --- | --- |
| Operação normal | Um líder, dois seguidores; cada escrita é confirmada pela maioria |
| Queda abrupta do líder | Nova eleição; escritas voltam em 1 a 2 s; o termo aumenta |
| Queda de um seguidor | Nenhum impacto nas escritas (a maioria continua de pé) |
| Dois nós fora (sem quórum) | Escritas e leituras linearizáveis bloqueiam; leitura local ainda responde |
| Partição de rede do líder | O lado com maioria elege novo líder; o isolado fica sem líder e depois volta como seguidor |

## Arquitetura

```
                 rede Docker "raft-net"
  ┌─────────┐  ┌─────────┐  ┌─────────┐
  │  etcd1  │◄─►  etcd2  │◄─►  etcd3  │   porta 2380: mensagens Raft entre os nós
  └────▲────┘  └────▲────┘  └────▲────┘   porta 2379: API dos clientes
       └────────────┼────────────┘
               ┌────┴────┐
               │ cliente │  grava demo/contador a cada 200 ms (HTTP/JSON)
               └─────────┘  e registra latência, falhas e recuperação
```

- `etcd1`, `etcd2`, `etcd3`: etcd v3.5.21, cada um com seu volume de dados.
- `cliente`: script Python só com biblioteca padrão (`cliente/cliente.py`). Tenta
  o nó preferido e, em caso de falha, passa para o próximo; cada tentativa tem
  prazo de 500 ms.

## Requisitos

- Docker com Docker Compose v2 (Docker Desktop no Windows/macOS ou Docker Engine no Linux).
- Nada mais: as imagens são baixadas no primeiro `up`.

## Como executar

```sh
docker compose up -d
```

Abra três terminais na pasta do projeto:

```sh
# Terminal 1: painel do cluster, atualizado a cada segundo
docker compose exec cliente python cliente.py status -w

# Terminal 2: log das escritas do cliente
docker compose logs -f --tail 5 cliente

# Terminal 3: comandos de falha (abaixo)
```

Para encerrar e apagar os dados:

```sh
docker compose down -v
```

## Cenários de falha

Substitua `etcdX` pelo nó indicado como `LÍDER` no painel.

### 1. Queda abrupta do líder

```sh
docker kill etcdX      # SIGKILL: simula travamento do processo
```

No log aparecem algumas linhas `FALHA`, depois `>>> RECUPERADO: ... (termo N -> N+1)`.
O painel mostra outro nó como líder. Para trazer o nó de volta:

```sh
docker start etcdX     # volta como seguidor e recupera o log
```

Observação: `docker stop` (SIGTERM) não serve para este cenário. No desligamento
gracioso o etcd transfere a liderança antes de sair e a troca leva cerca de 10 ms.

### 2. Perda de quórum

Com os três nós no ar, derrube dois:

```sh
docker kill etcdX etcdY
```

O log passa a mostrar só `FALHA` e, após 5 s, `>>> INDISPONÍVEL`. O nó que sobrou
(`etcdZ`) não aceita escritas nem leituras linearizáveis, mas ainda responde a
leituras locais, que podem estar desatualizadas:

```sh
docker compose exec cliente python cliente.py ler --no etcdZ          # falha
docker compose exec cliente python cliente.py ler --no etcdZ --local  # responde
```

Basta um nó voltar para o cluster retomar as escritas:

```sh
docker start etcdX
docker start etcdY
```

### 3. Partição de rede (opcional)

```sh
docker network disconnect raft-net etcdX   # isola o líder
docker exec etcdX etcdctl endpoint status -w table   # o isolado: "no leader"
docker network connect raft-net etcdX      # desfaz a partição
```

## Experimentos e métricas

```sh
# Derruba o líder 5 vezes e imprime o relatório (Windows PowerShell)
.\experimentos\queda_lider.ps1 -Rodadas 5

# Linux/macOS
sh experimentos/queda_lider.sh 5

# Relatório do CSV da carga (percentis e janelas de indisponibilidade)
docker compose exec cliente python cliente.py relatorio

# Vazão e latência com escritas concorrentes
docker compose exec cliente python cliente.py bench --n 6000 --clientes 32

# Repetir com outro timeout de eleição (ms)
docker compose down -v
ELECTION_TIMEOUT=500 HEARTBEAT=50 docker compose up -d        # Linux/macOS
$env:ELECTION_TIMEOUT=500; $env:HEARTBEAT=50; docker compose up -d   # PowerShell
```

O cliente grava cada tentativa em `dados/metricas.csv` (hora, nó, latência, termo,
revisão, erro).

### Resultados obtidos

Medidos em 03/12/2026 em um notebook com Windows 11 e Docker Desktop (WSL 2),
os quatro contêineres na mesma máquina. Os CSVs estão em `resultados/`.

**Tempo de recuperação após queda abrupta do líder** (da primeira falha até a
primeira escrita confirmada; 5 rodadas por configuração):

| Timeout de eleição | Heartbeat | Rodadas (s) | Média | Mín. | Máx. |
| --- | --- | --- | --- | --- | --- |
| 1000 ms (padrão) | 100 ms | 2,22 · 1,12 · 2,21 · 1,62 · 1,61 | 1,76 s | 1,12 s | 2,22 s |
| 500 ms | 50 ms | 1,06 · 0,51 · 1,66 · 1,06 · 0,51 | 0,96 s | 0,51 s | 1,66 s |

A resolução da medida é de cerca de 0,5 s (o prazo de cada tentativa do cliente).

**Outros cenários** (timeout de eleição padrão, uma observação cada):

| Cenário | Resultado |
| --- | --- |
| Desligamento gracioso do líder (`docker stop`) | 0,01 s sem gravar (liderança transferida) |
| Queda de um seguidor | nenhuma escrita perdida |
| Partição de rede do líder | 1,06 s sem gravar |
| Perda de quórum | nenhuma escrita aceita até um nó voltar; retomada poucos segundos depois do `docker start` |

**Latência e vazão de escrita** (cluster íntegro):

| Carga | Vazão | Latência média | p50 / p95 / p99 |
| --- | --- | --- | --- |
| 5 escritas/s (carga contínua, 460 escritas) | n/a | 7,0 ms | 6,3 / 10,6 / 16,1 ms |
| 1 cliente em laço (500 escritas) | 115 escritas/s | 8,7 ms | 7,4 / 17,9 / 31,6 ms |
| 32 clientes concorrentes (6000 escritas, 2 execuções) | 567 a 613 escritas/s | 52 a 56 ms | 48 / 93 / 126 ms |

## Limitações da solução

- Os três nós rodam na mesma máquina: não há latência real de rede nem falhas
  independentes de hardware; os números valem como ordem de grandeza.
- A resolução do tempo de recuperação é limitada pelo prazo de 500 ms do cliente.
- Poucas rodadas por cenário (5); não há intervalo de confiança.
- Não foram injetados atraso, perda de pacotes nem partições assimétricas
  (seria possível com `tc netem` ou Chaos Mesh).
- O cliente usa a API HTTP/JSON, mais lenta que o gRPC nativo; a vazão medida é
  conservadora.
- Sem TLS nem autenticação: configuração só para laboratório.
- O Raft tolera falhas por parada, não falhas bizantinas.

## Estrutura

```
docker-compose.yml          cluster de 3 nós etcd + cliente
cliente/cliente.py          carga, status, ler, bench, relatorio
experimentos/               scripts que derrubam o líder N vezes
resultados/                 CSVs das execuções relatadas acima
dados/                      CSV gerado pela execução atual (ignorado pelo git)
```

## Referências

- D. Ongaro e J. Ousterhout. *In Search of an Understandable Consensus Algorithm*. USENIX ATC, 2014, p. 305-319. https://www.usenix.org/conference/atc14/technical-sessions/presentation/ongaro
- Documentação do etcd v3.5. https://etcd.io/docs/v3.5/
- Visualização interativa do Raft. https://raft.github.io/
