# Upload adaptativo sobre 29ea0fd

**Recomendação em 28/12/2026** — testar `6c17238` contra `29ea0fd` antes de adotar. A candidata melhorou a vazão e o tempo de confirmação em testes controlados. Não há medição nova de velocidade no Telegram. O PC com RTX 4060 roda Linux e não tinha perfil padrão do InfinityDisk. Nenhuma sessão foi copiada.

## O que os três pares reais permitem concluir

Em `../id013-evidencias/ab-linux-29ea0fd.txt`, os pares Linux de 300 MiB foram sempre B2 e depois 29ea0fd. As vazões em MB/s foram 4,23 → 3,80, 3,18 → 4,88 e 2,49 → 5,20. O p50 de confirmação subiu de 680 → 1984, 898 → 1698 e 1538 → 1558 ms. O p95 caiu nos três. Seis hashes conferidos, sem FLOOD registrado. A base nova registrou zero retries e timeouts.

- No primeiro par, o RTT final nos sockets passou de aproximadamente 148–150 para 158–184 ms. A fila local p95 chegou a 2981 ms. As amostras de TCP são do fim do envio. Ordem fixa e variação de rota impedem atribuir a regressão a uma causa única.
- No terceiro envio de 29ea0fd, um socket confirmou 82 blocos com p95 de 10340 ms, outro 185 com p95 de 4190 ms. A menor ocupação já ajuda a distribuir o trabalho. Seis blocos enfileirados em cada um ainda representam tempos de escoamento muito diferentes.
- A base começa com seis vagas na principal, só abre extras após pelo menos um segundo e quatro blocos e pode criar até 24 tarefas disputando vagas. A fila medida inclui reserva de memória e vaga, exclui espera anterior no produtor. Não se podem somar os percentis de fila e ACK.
- No FUSE sem tamanho conhecido há acúmulo inicial até decidir o tipo do arquivo, uma barreira antes do último bloco e outra antes da publicação. A rodada preserva essas garantias. O primeiro ACK inclui leitura inicial, cifra e abertura. O tempo de publicação inclui as esperas de SendMedia.

## Decisões

O primeiro arquivo grande (acima de 10 MiB) usa as quatro conexões com duas vagas iniciais por conexão. Arquivos pequenos sozinhos mantêm a partida anterior. O controlador global de vazão continua ativo. O limite efetivo considera também a soma dos alvos dos canais abertos.

Cada canal estima os blocos em fila por `alvo × (1 − mínimo histórico / mínimo da rodada)`, só com blocos completos. A rodada contém tantas confirmações quanto o alvo. Abaixo de um bloco de fila, aumenta uma vaga, ou duas se já passou da sondagem inicial e a fila está abaixo de meio bloco. Acima de 1,75, reduz uma. De duas a doze vagas por canal, com no máximo 24 blocos de 512 KiB no semáforo compartilhado. Esses 12 MiB não incluem as cópias de RPC, o corpo HTTP nem os buffers preexistentes por fluxo. No piso, a referência sobe gradualmente se a rota ficou mais lenta. Pausa por FLOOD ou reinício da amostragem após ociosidade limpa a referência.

A reserva FIFO antes de criar a tarefa mantém só um bloco novo por produtor aguardando despacho. Os retries conservam a permissão de memória e voltam para a fila de vagas. Um FLOOD preserva o maior prazo, reduz a janela e retoma pela principal. A recuperação de transporte só usa a principal como último recurso quando todas estão indisponíveis. Sem mudança no cache, cifra, índices das partes ou ordem de download.

**Custo possível** — menor antecipação da leitura pode deixar a rede esperando a origem. O p95 local pode cair só porque a espera mudou de lugar. Comparar tempo total e bytes por segundo. O resumo acrescenta `primeiro_ack` desde o início do PUT, `dreno` acumulado em concluir até confirmar os blocos e `publicacao` acumulada até o retorno de SendMedia. Interpretar em envios concluídos. Zero pode significar etapa ausente.

## Comparação controlada

[Saída dos simuladores e validações](vazao-013-adaptativa.txt). Em `test/janelas.sh`, base é 29ea0fd, partida é a mesma base abrindo quatro conexões com oito vagas e atual usa o código de produção de 6c17238. Cada indicador dos 14 cenários é a mediana de 31 sementes. Início mede o primeiro ACK e dreno mede do último despacho ao último ACK. Os dois intervalos virtuais não incluem as etapas do WebDAV.

- Misto, 300 MiB virtuais — 4,948 → 5,126 MB/s, p50 de 1779 → 1182 ms, p95 de 4641 → 3013 ms e dreno de 4289 → 2209 ms. Só antecipar a abertura deu 5,070 MB/s e p95 de 4669 ms.
- Assimétrico — 8,314 → 8,967 MB/s, dreno de 6152 → 3124 ms. O p50 piorou de 532 para 556 ms.
- Compartilhado — 4,545 MB/s nas duas versões, p95 de 2807 → 1443 ms. Quatro arquivos compartilhando acesso ficaram em 3,492 MB/s agregados.
- Longo com pausas, 1800 MiB — 4,936 → 4,959 MB/s, p95 de 3838 → 2666 ms. Capacidade variável — 4,320 → 4,348 MB/s. Ganho pequeno em regime longo.
- Dois arquivos — 5,072 → 5,129 MB/s, diferença entre conclusões de 274 → 379 ms. A distribuição virtual alterna os arquivos e não mede justiça do executor.
- No simulador antigo com 3% de falhas e RTT de 800 ms, 6,104 → 6,254 MB/s. Com esse RTT sem falhas o p95 subiu de 1573 para 1611 ms. Não há ganho universal.

Os perfis gerados variam RTT, tempo de abertura, serviço de cada socket, acesso comum, pausas, arquivos e capacidade ao longo da execução. Sete sementes por perfil, execução central por vazão, kB/s inteiros. No primeiro grupo de 256, o protótipo com média de ACKs por rodada e subida inicial mais rápida perdeu mais de 1% em 114 perfis. O mínimo por rodada com sondagem inicial reduziu esse número para dez. Parâmetros escolhidos com esse grupo e os cenários fixos.

Nos 256 perfis seguintes, reservados para verificação, o p50 por posto da variação de vazão foi +1,459%, contra +0,869% só com abertura antecipada. A candidata ganhou mais de 1% em 139, perdeu mais de 1% em 26 e teve p95 menor em 239. Pior perda de 3,941%. Só a abertura teve quatro perdas acima de 1% e pior perda de 12,554%. Os dois grupos usam o mesmo gerador. Esses percentuais não estimam probabilidades no Telegram.

Os simuladores verificam índices e limites com eventos virtuais. Não incluem TCP real, cotas, MTProto, custo do produtor, pausas 420 nem publicação. O modelo antigo repete a parte recusada imediatamente. Os testes Tokio exercitam o controlador com quatro produtores, cancelamento e esperas, sem enviar RPCs.

A base passou nos 48 testes padrão. A candidata passou nos 53, incluindo uma espera integral de um segundo com nova indicação mais curta. O SHA-256 dos 300 MiB cifrados e relidos pelo WebDAV em memória coincidiu nas duas versões. O teste FUSE de cancelamento preservou o conteúdo anterior. O Clippy passou em Linux e Windows GNU para as duas versões. O roteiro Python também passou em uma montagem FUSE temporária com armazenamento em memória e cifra, dois arquivos simultâneos de 32 MiB, hashes conferidos e remoção verificada.

## Reprodução

Executar exclusivamente por SSH em `pc-gpu`, depois de verificar a RTX 4060, em checkout isolado. Para comparação, exportar só código versionado, nunca credenciais. Na raiz da candidata no PC de testes, com Rust disponível e histórico Git, usar os comandos abaixo. Sem Git, fornecer o mesmo arquivo base exportado.

```sh
set -eu
nvidia-smi --query-gpu=name --format=csv,noheader | grep 'RTX 4060'
lab=$(mktemp -d)
export XDG_CONFIG_HOME="$lab/config" XDG_CACHE_HOME="$lab/cache" XDG_DATA_HOME="$lab/data"
export PORTABLE_EXECUTABLE_DIR="$lab/portable" CARGO_PROFILE_DEV_DEBUG=0
mkdir -p "$XDG_CONFIG_HOME" "$XDG_CACHE_HOME" "$XDG_DATA_HOME" "$PORTABLE_EXECUTABLE_DIR"
git show 29ea0fd:src-tauri/src/telegram/upload.rs > "$lab/base.rs"
bash test/janelas.sh "$lab/base.rs"
bash test/vazao.sh "$lab/base.rs"
cd src-tauri
cargo fmt --all -- --check
cargo test --locked --all-targets -- --nocapture
cargo test --locked --lib hash_300_mib -- --ignored --nocapture
cargo test --locked --lib fuse_substituicao_cancelada -- --ignored
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-targets --target x86_64-pc-windows-gnu -- -D warnings
```

## A/B real pendente em Linux e Windows

1. Usar apenas uma montagem de teste isolada e já autenticada no PC GPU, sem Premium. Manter intactos o app do usuário e seu perfil. Usar binários separados da base A e candidata B, mesmo perfil de compilação, DC, conta, rota, versão do rclone, cifra e modo direto com `--vfs-cache-mode=off`. Registrar hashes dos executáveis. Não alternar durante esperas pendentes.
2. Executar seis pares de 300 MiB em ordem AB, BA, BA, AB, AB, BA. Alternar somente o backend de teste entre rodadas. Separar partidas frias de envios com pool aquecido. Registrar também 32 MiB, 1800 MiB e dois arquivos simultâneos por versão. Rodar cada comando uma vez por condição, com a letra do binário efetivamente montado.
3. Por SSH no PC GPU, usar `python3 test/ab-montagem.py /caminho/da/montagem A`. Para o duplo acrescentar `--arquivos 2`, para o longo `--mib 1800`. No Windows usar Python 3 e a raiz da unidade de teste no lugar da pasta. Confirmar manualmente que a letra corresponde à montagem WinFsp isolada. O script valida SSH e GPU, e no Linux exige fuse.rclone. Não inicia o app nem lê o perfil.
4. Cada envio gera bytes determinísticos em memória, usa nome exclusivo e mede até o fechamento. As leituras de verificação começam após todos os envios. Só remove o próprio arquivo após conferir SHA-256. Em falha, conferir os nomes registrados e preservar divergências para diagnóstico. A leitura pela montagem pode usar cache de leitura. Confirmar GET no log antes de classificar como download remoto.
5. Salvar JSON, linhas de resumo do backend e amostras de RTT e retransmissão por socket durante cada execução. Comparar diferenças dentro de cada par, medianas por SO, dispersão, primeiro par, cauda e tempos individuais. Incluir todas as esperas 420. Não adotar se houver falha de integridade, cancelamento, espera ou regressão sustentada. Windows GNU foi verificado por compilação cruzada, sem execução nativa.
