"""Uma rodada no pc-gpu por SSH, em montagem de teste direta ja autenticada."""
import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

MIB = 1024 * 1024


def conferir_destino(raiz):
    gpu = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"], text=True
    )
    if not os.getenv("SSH_CONNECTION") or "RTX 4060" not in gpu:
        raise SystemExit("Requer SSH em pc-gpu com RTX 4060")
    if not os.path.ismount(raiz) or raiz == Path(Path.home().anchor):
        raise SystemExit("Indique a raiz da montagem isolada")
    if os.name == "posix":
        tipo = subprocess.check_output(
            ["findmnt", "-n", "-o", "FSTYPE", "--target", str(raiz)], text=True
        ).strip()
        if tipo != "fuse.rclone":
            raise SystemExit("Montagem diferente de fuse.rclone")


def enviar(destino, mib, indice):
    origem = hashlib.sha256()
    inicio = time.perf_counter()
    with destino.open("xb") as saida:
        for n in range(mib):
            dados = hashlib.shake_256(f"id013-{indice}-{n}".encode()).digest(MIB)
            origem.update(dados)
            if saida.write(dados) != len(dados):
                raise OSError("Escrita parcial")
    return origem.hexdigest(), inicio, time.perf_counter()


def conferir_leitura(destino, esperado):
    inicio = time.perf_counter()
    recebido = hashlib.sha256()
    with destino.open("rb") as entrada:
        while bloco := entrada.read(MIB):
            recebido.update(bloco)
    if recebido.hexdigest() != esperado:
        raise OSError(f"SHA-256 divergente em {destino.name}")
    return time.perf_counter() - inicio


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("montagem", type=Path)
    parser.add_argument("versao", choices=["A", "B"])
    parser.add_argument("--mib", type=int, choices=[32, 300, 1800], default=300)
    parser.add_argument("--arquivos", type=int, choices=[1, 2, 4], default=1)
    args = parser.parse_args()
    raiz = args.montagem.resolve(strict=True)
    conferir_destino(raiz)
    nomes = [raiz / f"bench-{uuid.uuid4().hex}.bin" for _ in range(args.arquivos)]
    print(json.dumps(dict(versao=args.versao, mib=args.mib, inicio=time.time(),
                          arquivos=[p.name for p in nomes])), flush=True)
    with concurrent.futures.ThreadPoolExecutor(args.arquivos) as pool:
        envios = [pool.submit(enviar, p, args.mib, i) for i, p in enumerate(nomes)]
        resultados = [f.result() for f in envios]
    total = max(t for _, _, t in resultados) - min(t for _, t, _ in resultados)
    print(json.dumps(dict(segundos=total, MB_s=args.arquivos*args.mib*MIB/total/1e6,
                          por_arquivo_s=[fim-ini for _, ini, fim in resultados])), flush=True)
    for p, (sha, _, _) in zip(nomes, resultados):
        leitura = conferir_leitura(p, sha)
        p.unlink()
        print(json.dumps(dict(arquivo=p.name, sha256=sha, leitura_s=leitura,
                              removido=True)), flush=True)


if __name__ == "__main__":
    main()
