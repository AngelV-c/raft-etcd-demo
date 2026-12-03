#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Cliente de demonstração para um cluster etcd (Raft) de 3 nós.

Usa apenas a biblioteca padrão do Python e a API HTTP/JSON do etcd
(gRPC-gateway), então não há dependências para instalar.

Subcomandos:
  carga      grava continuamente e registra latência, falhas e tempo de recuperação
  status     mostra líder, termo e índice Raft de cada nó (-w atualiza a cada segundo)
  lider      imprime só o nome do líder atual (para scripts)
  ler       lê a chave de demonstração (--local = leitura serializável, sem quórum)
  bench      mede vazão e latência com escritas concorrentes
  relatorio  resume o CSV gerado pela carga (percentis e janelas de indisponibilidade)
"""
import argparse
import base64
import csv
import http.client
import json
import math
import os
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from urllib.parse import urlparse

ENDPOINTS = [
    e.strip()
    for e in os.environ.get(
        "ETCD_ENDPOINTS",
        "http://127.0.0.1:2379,http://127.0.0.1:22379,http://127.0.0.1:32379",
    ).split(",")
    if e.strip()
]
# Quando o script roda fora do Docker, as portas publicadas identificam os nós.
NOMES_LOCAIS = {2379: "etcd1", 22379: "etcd2", 32379: "etcd3"}
CHAVE = "demo/contador"

USAR_COR = not os.environ.get("NO_COLOR") and (
    sys.stdout.isatty() or bool(os.environ.get("FORCE_COLOR"))
)
VERDE, VERMELHO, AMARELO, CIANO, NEGRITO, FIM = (
    ("\033[32m", "\033[31m", "\033[33m", "\033[36m", "\033[1m", "\033[0m")
    if USAR_COR
    else ("", "", "", "", "", "")
)

# Sem proxy: as requisições vão direto aos nós.
_abridor = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class ErroEtcd(Exception):
    """Falha ao falar com um nó (rede, tempo esgotado ou erro do etcd)."""


def b64(texto):
    return base64.b64encode(texto.encode()).decode()


def nome(endpoint):
    u = urlparse(endpoint)
    if u.hostname in ("127.0.0.1", "localhost"):
        return NOMES_LOCAIS.get(u.port, f"{u.hostname}:{u.port}")
    return u.hostname


def explicar(erro):
    if isinstance(erro, (TimeoutError, socket.timeout)) or "timed out" in str(erro):
        return "tempo esgotado"
    if isinstance(erro, ConnectionRefusedError):
        return "conexão recusada"
    if isinstance(erro, socket.gaierror):
        return "nó inacessível"
    if isinstance(erro, (ConnectionResetError, http.client.RemoteDisconnected)):
        return "conexão encerrada"
    return str(erro) or erro.__class__.__name__


def chamar(endpoint, caminho, corpo, timeout):
    """POST JSON na API v3 do etcd. Levanta ErroEtcd em qualquer falha."""
    req = urllib.request.Request(
        endpoint + caminho,
        data=json.dumps(corpo).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with _abridor.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            dados = json.loads(e.read().decode())
            msg = dados.get("message") or dados.get("error") or f"HTTP {e.code}"
        except Exception:
            msg = f"HTTP {e.code}"
        raise ErroEtcd(msg) from None
    except urllib.error.URLError as e:
        raise ErroEtcd(explicar(e.reason)) from None
    except (OSError, http.client.HTTPException, ValueError) as e:
        raise ErroEtcd(explicar(e)) from None


def chamar_com_prazo(endpoint, caminho, corpo, timeout):
    """Como chamar(), mas com prazo rígido.

    O timeout do socket não cobre a resolução de nomes: o DNS de um contêiner
    parado pode travar por vários segundos. A chamada roda em uma thread e é
    abandonada quando o prazo estoura, para que a medição não seja inflada.
    """
    caixa = {}

    def alvo():
        try:
            caixa["r"] = chamar(endpoint, caminho, corpo, timeout)
        except ErroEtcd as e:
            caixa["e"] = e

    t = threading.Thread(target=alvo, daemon=True)
    t.start()
    t.join(timeout + 0.05)
    if "r" in caixa:
        return caixa["r"]
    raise caixa.get("e") or ErroEtcd("tempo esgotado")


def agora():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def percentil(valores_ordenados, p):
    if not valores_ordenados:
        return float("nan")
    i = max(0, math.ceil(p / 100 * len(valores_ordenados)) - 1)
    return valores_ordenados[i]


# --------------------------------------------------------------------------
# carga: escreve continuamente e mede latência e tempo de recuperação
# --------------------------------------------------------------------------
def carga(args):
    n = len(ENDPOINTS)
    preferido = 0
    seq = 0
    termo_anterior = None
    fora_desde = None  # início da primeira tentativa que falhou desde o último sucesso
    avisou_quorum = False
    latencias = []
    recuperacoes = []
    total_falhas = 0

    def encerrar(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, encerrar)

    arq = None
    escritor = None
    if args.csv:
        os.makedirs(os.path.dirname(os.path.abspath(args.csv)), exist_ok=True)
        novo = not os.path.exists(args.csv) or os.path.getsize(args.csv) == 0
        arq = open(args.csv, "a", newline="", encoding="utf-8")
        escritor = csv.writer(arq)
        if novo:
            escritor.writerow(
                ["hora", "inicio_epoch", "seq", "ok", "no", "latencia_ms", "termo", "revisao", "erro"]
            )

    def registrar(t0, ok, no, lat, termo="", rev="", erro=""):
        if escritor:
            escritor.writerow(
                [datetime.fromtimestamp(t0).isoformat(timespec="milliseconds"),
                 f"{t0:.4f}", seq, int(ok), no, f"{lat:.2f}", termo, rev, erro]
            )
            arq.flush()

    # Espera o cluster ficar pronto antes de começar a contar.
    print(f"{CIANO}Aguardando o cluster eleger um líder...{FIM}", flush=True)
    while True:
        try:
            chamar_com_prazo(ENDPOINTS[preferido], "/v3/kv/put",
                             {"key": b64(CHAVE), "value": b64("0")}, args.timeout)
            break
        except ErroEtcd:
            preferido = (preferido + 1) % n
            time.sleep(0.3)
    print(f"{CIANO}Cluster pronto. Gravando '{CHAVE}' a cada {args.intervalo*1000:.0f} ms "
          f"(timeout {args.timeout*1000:.0f} ms por tentativa).{FIM}", flush=True)

    try:
        while True:
            seq += 1
            for tentativa in range(n):
                idx = (preferido + tentativa) % n
                ep = ENDPOINTS[idx]
                t0 = time.time()
                try:
                    r = chamar_com_prazo(ep, "/v3/kv/put",
                                         {"key": b64(CHAVE), "value": b64(str(seq))},
                                         args.timeout)
                except ErroEtcd as e:
                    lat = (time.time() - t0) * 1000
                    total_falhas += 1
                    if fora_desde is None:
                        fora_desde = t0
                    registrar(t0, False, nome(ep), lat, erro=str(e))
                    print(f"{agora()}  {VERMELHO}FALHA{FIM}  seq={seq:<5} via={nome(ep)}  {e}",
                          flush=True)
                    continue

                t1 = time.time()
                lat = (t1 - t0) * 1000
                cab = r.get("header", {})
                termo = cab.get("raft_term", "?")
                rev = cab.get("revision", "?")
                latencias.append(lat)
                registrar(t0, True, nome(ep), lat, termo, rev)
                if fora_desde is not None:
                    dur = t1 - fora_desde
                    recuperacoes.append(dur)
                    mudou = (f" (termo {termo_anterior} -> {termo})"
                             if termo_anterior not in (None, termo) else "")
                    print(f"{agora()}  {AMARELO}{NEGRITO}>>> RECUPERADO: {dur:.2f} s sem "
                          f"conseguir gravar{mudou}{FIM}", flush=True)
                    fora_desde = None
                    avisou_quorum = False
                print(f"{agora()}  {VERDE}OK{FIM}     seq={seq:<5} via={nome(ep)}  "
                      f"termo={termo}  rev={rev}  {lat:.1f} ms", flush=True)
                termo_anterior = termo
                preferido = idx
                break
            else:
                # Nenhum nó aceitou a escrita: na próxima rodada começa por outro nó
                # e tenta de novo logo, para medir a recuperação com precisão.
                preferido = (preferido + 1) % n
                if not avisou_quorum and time.time() - fora_desde > 5:
                    print(f"{agora()}  {VERMELHO}{NEGRITO}>>> INDISPONÍVEL há mais de 5 s: "
                          f"provável perda de quórum (escritas bloqueadas){FIM}", flush=True)
                    avisou_quorum = True
                time.sleep(min(args.intervalo, 0.1))
                continue
            time.sleep(args.intervalo)
    except KeyboardInterrupt:
        pass
    finally:
        if arq:
            arq.close()
        lat_ord = sorted(latencias)
        print(f"\n{NEGRITO}Resumo da carga{FIM}")
        print(f"  escritas confirmadas : {len(latencias)}")
        print(f"  tentativas com falha : {total_falhas}")
        if lat_ord:
            print(f"  latência p50/p95/p99 : {percentil(lat_ord, 50):.1f} / "
                  f"{percentil(lat_ord, 95):.1f} / {percentil(lat_ord, 99):.1f} ms")
        if recuperacoes:
            print("  recuperações (s)     : " + ", ".join(f"{d:.2f}" for d in recuperacoes))


# --------------------------------------------------------------------------
# status: quem é o líder, termo e índice de cada nó
# --------------------------------------------------------------------------
def coletar_status(timeout):
    """Consulta todos os nós em paralelo, com prazo rígido por nó."""
    resultado = [None] * len(ENDPOINTS)

    def consultar(i, ep):
        try:
            resultado[i] = (ep, chamar_com_prazo(ep, "/v3/maintenance/status", {}, timeout))
        except ErroEtcd as e:
            resultado[i] = (ep, e)

    threads = [threading.Thread(target=consultar, args=(i, ep), daemon=True)
               for i, ep in enumerate(ENDPOINTS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return resultado


def desenhar_status(resultado):
    ids = {st.get("header", {}).get("member_id"): nome(ep)
           for ep, st in resultado if isinstance(st, dict)}
    linhas = [f"{NEGRITO}{'NÓ':<7}{'ESTADO':<9}{'PAPEL':<12}{'TERMO':>6}"
              f"{'ÍNDICE RAFT':>13}{'REVISÃO':>9}{'BANCO':>9}{FIM}"]
    vivos = 0
    lider = None
    termo = None
    for ep, st in resultado:
        if not isinstance(st, dict):
            linhas.append(f"{nome(ep):<7}{VERMELHO}{'FORA':<9}{FIM}{'-':<12}{'-':>6}{'-':>13}{'-':>9}{'-':>9}")
            continue
        vivos += 1
        cab = st.get("header", {})
        id_lider = st.get("leader", "0")
        if id_lider in ("", "0"):
            papel, cor = "sem líder", AMARELO
        elif id_lider == cab.get("member_id"):
            papel, cor = "LÍDER", VERDE + NEGRITO
            lider = nome(ep)
            termo = st.get("raftTerm")
        else:
            papel, cor = "seguidor", ""
            lider = lider or ids.get(id_lider)
        tam = int(st.get("dbSize", 0)) / 1024
        linhas.append(
            f"{nome(ep):<7}{VERDE}{'no ar':<9}{FIM}{cor}{papel:<12}{FIM}"
            f"{st.get('raftTerm', '-'):>6}{st.get('raftIndex', '-'):>13}"
            f"{cab.get('revision', '-'):>9}{tam:>6.0f} kB"
        )
    total = len(resultado)
    maioria = total // 2 + 1
    if vivos >= maioria and lider:
        rodape = (f"{VERDE}Quórum OK{FIM}: {vivos} de {total} nós no ar "
                  f"(maioria = {maioria}). Líder: {NEGRITO}{lider}{FIM}"
                  + (f", termo {termo}." if termo else "."))
    elif vivos >= maioria:
        rodape = f"{AMARELO}Eleição em andamento{FIM}: {vivos} de {total} nós no ar, ainda sem líder."
    else:
        rodape = (f"{VERMELHO}{NEGRITO}SEM QUÓRUM{FIM}: {vivos} de {total} nós no ar "
                  f"(maioria = {maioria}). Escritas bloqueadas.")
    return "\n".join(linhas) + "\n\n" + rodape


def lider(args):
    """Imprime só o nome do líder (útil em scripts: docker kill $(... lider))."""
    for ep, st in coletar_status(args.timeout):
        if isinstance(st, dict) and st.get("leader", "0") not in ("", "0") \
                and st.get("leader") == st.get("header", {}).get("member_id"):
            print(nome(ep))
            return
    sys.exit("sem líder no momento")


def status(args):
    if not args.watch:
        print(desenhar_status(coletar_status(args.timeout)))
        return
    try:
        while True:
            texto = desenhar_status(coletar_status(args.timeout))
            sys.stdout.write("\033[2J\033[H")
            print(f"{CIANO}Cluster etcd  |  {agora()}  |  Ctrl+C para sair{FIM}\n")
            print(texto, flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        pass


# --------------------------------------------------------------------------
# ler: leitura linearizável (padrão) ou serializável (--local)
# --------------------------------------------------------------------------
def ler(args):
    corpo = {"key": b64(CHAVE)}
    if args.local:
        corpo["serializable"] = True
    alvos = [ep for ep in ENDPOINTS if nome(ep) == args.no] if args.no else ENDPOINTS
    if not alvos:
        sys.exit(f"Nó desconhecido: {args.no}")
    modo = "serializável (local, sem quórum)" if args.local else "linearizável (exige quórum)"
    for ep in alvos:
        try:
            r = chamar_com_prazo(ep, "/v3/kv/range", corpo, args.timeout)
        except ErroEtcd as e:
            print(f"{VERMELHO}FALHA{FIM}  leitura {modo} via {nome(ep)}: {e}")
            continue
        kvs = r.get("kvs", [])
        valor = base64.b64decode(kvs[0]["value"]).decode() if kvs else "(vazio)"
        print(f"{VERDE}OK{FIM}     leitura {modo} via {nome(ep)}: {CHAVE} = {valor} "
              f"(rev {r.get('header', {}).get('revision', '?')})")
        return
    sys.exit(1)


# --------------------------------------------------------------------------
# bench: vazão e latência com escritas concorrentes (conexões persistentes)
# --------------------------------------------------------------------------
def bench(args):
    restante = [args.n]
    trava = threading.Lock()
    latencias = []
    erros = [0]

    def trabalhador(i):
        u = urlparse(ENDPOINTS[i % len(ENDPOINTS)])
        con = http.client.HTTPConnection(u.hostname, u.port, timeout=args.timeout)
        corpo = json.dumps({"key": b64(f"bench/{i}"), "value": b64("x" * args.tamanho)})
        minhas = []
        meus_erros = 0
        while True:
            with trava:
                if restante[0] <= 0:
                    break
                restante[0] -= 1
            t0 = time.perf_counter()
            try:
                con.request("POST", "/v3/kv/put", body=corpo,
                            headers={"Content-Type": "application/json"})
                resp = con.getresponse()
                resp.read()
                if resp.status != 200:
                    raise OSError(f"HTTP {resp.status}")
                minhas.append((time.perf_counter() - t0) * 1000)
            except (OSError, http.client.HTTPException):
                meus_erros += 1
                con.close()
                con = http.client.HTTPConnection(u.hostname, u.port, timeout=args.timeout)
        con.close()
        with trava:
            latencias.extend(minhas)
            erros[0] += meus_erros

    print(f"Bench: {args.n} escritas, {args.clientes} clientes concorrentes, "
          f"valor de {args.tamanho} bytes...")
    inicio = time.perf_counter()
    threads = [threading.Thread(target=trabalhador, args=(i,)) for i in range(args.clientes)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    dur = time.perf_counter() - inicio
    lat = sorted(latencias)
    print(f"  duração            : {dur:.2f} s")
    print(f"  escritas ok / erro : {len(lat)} / {erros[0]}")
    if lat:
        print(f"  vazão              : {len(lat) / dur:.0f} escritas/s")
        print(f"  latência média     : {sum(lat) / len(lat):.2f} ms")
        print(f"  latência p50/p95/p99: {percentil(lat, 50):.2f} / "
              f"{percentil(lat, 95):.2f} / {percentil(lat, 99):.2f} ms")


# --------------------------------------------------------------------------
# relatorio: resume o CSV da carga
# --------------------------------------------------------------------------
def relatorio(args):
    if not os.path.exists(args.csv):
        sys.exit(f"Arquivo não encontrado: {args.csv}")
    with open(args.csv, newline="", encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    if not linhas:
        sys.exit("CSV vazio.")

    ok = [l for l in linhas if l["ok"] == "1"]
    lat = sorted(float(l["latencia_ms"]) for l in ok)
    janelas = []
    aberta = None
    termo_ant = None
    for l in linhas:
        t0 = float(l["inicio_epoch"])
        if l["ok"] == "0":
            if aberta is None:
                aberta = {"inicio": t0, "hora": l["hora"], "falhas": 0, "termo_antes": termo_ant}
            aberta["falhas"] += 1
        else:
            if aberta is not None:
                aberta["dur"] = t0 + float(l["latencia_ms"]) / 1000 - aberta["inicio"]
                aberta["termo_depois"] = l["termo"]
                janelas.append(aberta)
                aberta = None
            termo_ant = l["termo"]

    print(f"{NEGRITO}Relatório de {args.csv}{FIM}")
    print(f"  período              : {linhas[0]['hora']}  até  {linhas[-1]['hora']}")
    print(f"  escritas confirmadas : {len(ok)}")
    print(f"  tentativas com falha : {len(linhas) - len(ok)}")
    if lat:
        print(f"  latência média       : {sum(lat) / len(lat):.2f} ms")
        print(f"  latência p50/p95/p99 : {percentil(lat, 50):.2f} / {percentil(lat, 95):.2f} / "
              f"{percentil(lat, 99):.2f} ms   (máx {lat[-1]:.1f} ms)")
    print(f"\n{NEGRITO}Janelas de indisponibilidade (da 1ª falha até a 1ª escrita confirmada){FIM}")
    if not janelas and aberta is None:
        print("  nenhuma")
    for i, j in enumerate(janelas, 1):
        print(f"  {i}. início {j['hora'][11:]}  duração {j['dur']:6.2f} s  "
              f"falhas {j['falhas']:>3}  termo {j['termo_antes']} -> {j['termo_depois']}")
    if aberta is not None:
        print(f"  (em aberto desde {aberta['hora'][11:]}, {aberta['falhas']} falhas, sem recuperação)")


def main():
    for fluxo in (sys.stdout, sys.stderr):
        try:
            fluxo.reconfigure(encoding="utf-8")
        except Exception:
            pass

    p = argparse.ArgumentParser(description="Cliente de demonstração etcd/Raft")
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("carga", help="grava continuamente e mede recuperação")
    c.add_argument("--intervalo", type=float, default=0.2, help="pausa entre escritas (s)")
    c.add_argument("--timeout", type=float, default=0.5, help="timeout por tentativa (s)")
    c.add_argument("--csv", default="", help="arquivo CSV de saída")
    c.set_defaults(func=carga)

    s = sub.add_parser("status", help="líder, termo e índice de cada nó")
    s.add_argument("-w", "--watch", action="store_true", help="atualiza a cada segundo")
    s.add_argument("--timeout", type=float, default=0.8)
    s.set_defaults(func=status)

    li = sub.add_parser("lider", help="imprime o nome do líder atual")
    li.add_argument("--timeout", type=float, default=0.8)
    li.set_defaults(func=lider)

    l = sub.add_parser("ler", help="lê a chave de demonstração")
    l.add_argument("--local", action="store_true", help="leitura serializável (sem quórum)")
    l.add_argument("--no", default="", help="nó específico, ex.: etcd3")
    l.add_argument("--timeout", type=float, default=3.0)
    l.set_defaults(func=ler)

    b = sub.add_parser("bench", help="vazão e latência com escritas concorrentes")
    b.add_argument("--n", type=int, default=2000, help="total de escritas")
    b.add_argument("--clientes", type=int, default=8, help="clientes concorrentes")
    b.add_argument("--tamanho", type=int, default=64, help="bytes do valor")
    b.add_argument("--timeout", type=float, default=5.0)
    b.set_defaults(func=bench)

    r = sub.add_parser("relatorio", help="resume o CSV da carga")
    r.add_argument("--csv", default="/dados/metricas.csv")
    r.set_defaults(func=relatorio)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
