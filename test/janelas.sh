#!/usr/bin/env bash
# Eventos virtuais. O argumento opcional e o upload.rs exportado de 29ea0fd.
set -euo pipefail
export LC_ALL=C
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fonte=src-tauri/src/telegram/upload.rs
if [[ -n ${1:-} ]]; then
    cp "$1" "$tmp/base"
else
    git show "29ea0fd:$fonte" > "$tmp/base"
fi
for versao in base partida atual; do
    arquivo=$tmp/base
    if [[ $versao == atual ]]; then arquivo=$fonte; fi
    {
        echo 'use std::time::{Duration, Instant}; const UP_PARTE: usize = 524288;'
        sed -n '/^pub(super) const MAX:/,/^const CONEXOES:/p; /^struct Janela {/,/^pub(super) struct Controle {/ { /^pub(super) struct Controle {/!p; }' "$arquivo" | sed 's/pub(super) //'
        cat test/janelas.rs
    } > "$tmp/sim.rs"
    rustc -O --edition=2021 -A dead_code --cfg "$versao" "$tmp/sim.rs" -o "$tmp/sim"
    echo "$versao"
    "$tmp/sim" | tee "$tmp/$versao.txt" | grep -v "^perfil "
done
for versao in partida atual; do
  for fim in 256 512; do
    echo "$versao vs base (perfis $((fim-255))..$fim)"
    awk -v fim="$fim" '
        $2<=fim-256 || $2>fim {next}
        $1 != "perfil" {next}
        NR==FNR {taxa[$2]=$3; p95[$2]=$5; next}
        {printf "%.3f %.3f %d\n", 100*($3/taxa[$2]-1), 100*($5/p95[$2]-1), $2}
    ' "$tmp/base.txt" "$tmp/$versao.txt" | LC_ALL=C sort -n > "$tmp/deltas"
    awk '
        $1 > 1 {ganho++}
        $1 < -1 {perda++}
        $2 < 0 {ack++}
        NR==1 || NR==13 || NR==128 || NR==244 {print "rank",NR,"delta_taxa%",$1,"delta_p95%",$2,"id",$3}
        END {if (NR!=256) exit 1; print "acima_1%",ganho+0,"abaixo_-1%",perda+0,"p95_menor",ack+0}
    ' "$tmp/deltas"
  done
done
