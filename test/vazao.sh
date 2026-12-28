#!/usr/bin/env bash
# Executar na raiz do checkout. Apenas eventos virtuais, nenhum acesso ao Telegram.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fonte=src-tauri/src/telegram/upload.rs
if [[ -n ${1:-} ]]; then
  cp "$1" "$tmp/base" # snapshot de bfa14c1 ou 29ea0fd em host sem checkout
else
  git show "bfa14c1:$fonte" > "$tmp/base"
fi
for versao in base atual; do
  arquivo=$fonte
  if [[ $versao == base ]]; then arquivo=$tmp/base; fi
  {
    echo 'use std::time::{Instant, Duration}; const UP_PARTE:usize=524288;'
    sed -n '/^pub(super) const MAX:/,/^const CONEXOES:/p; /^struct Janela {/,/^pub(super) struct Controle {/ { /^pub(super) struct Controle {/!p; }' "$arquivo" | sed 's/pub(super) //'
    if [[ $versao == base ]] && grep -q 'fn reservar(' "$arquivo"; then
      # Janela de 29ea0fd.
      cat <<'RS'
impl Janela {
    fn despachar(&mut self, agora: Instant) -> Option<usize> {
        let i = self.reservar(agora)?;
        self.renovar[i] = false;
        Some(i)
    }
    fn retorno(&mut self, i: usize, agora: Instant, ack: Duration, erro: bool) {
        if erro { self.falha(i, agora); }
        else { self.confirmar(UP_PARTE, agora, ack); }
        self.ativos[i] -= 1;
    }
}
RS
    elif [[ $versao == base ]]; then
      # Adaptador do round-robin e da falha de Controle::vaga/falha da 0.13.0.
      cat <<'RS'
impl Janela {
    fn despachar(&mut self, agora: Instant) -> Option<usize> {
        if self.ativos >= self.limite || agora < self.ate { return None; }
        self.ativos += 1;
        let i = self.proxima % self.conexoes;
        self.proxima += 1;
        Some(i)
    }
    fn retorno(&mut self, i: usize, agora: Instant, _: Duration, erro: bool) {
        self.ativos -= 1;
        if !erro { self.confirmar(UP_PARTE, agora); }
        else if i != 0 { self.falhou = true; self.conexoes = 1; }
    }
}
RS
    else
      cat <<'RS'
impl Janela {
    fn despachar(&mut self, agora: Instant) -> Option<usize> {
        let i = self.reservar(agora, true)?;
        self.renovar[i] = false;
        Some(i)
    }
    fn retorno(&mut self, i: usize, agora: Instant, ack: Duration, erro: bool) {
        if erro { self.falha(i, agora); }
        else { self.confirmar(i, UP_PARTE, agora, ack); }
        self.ativos[i] -= 1;
    }
}
RS
    fi
    cat test/vazao.rs
  } > "$tmp/sim.rs"
  rustc --edition=2021 -A dead_code "$tmp/sim.rs" -o "$tmp/sim"
  echo "$versao"
  "$tmp/sim"
done
