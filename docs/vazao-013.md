# Transferências diretas a partir de bfa14c1

Rodada seguinte sobre `29ea0fd` em [Upload adaptativo](vazao-013-adaptativa.md). Os números abaixo são históricos.

## O que sabemos

O A/B anterior em Linux mediu B2 (dd04161 com vendor owncloud de 897b5f3), com 300 MiB por envio. Mediana de 2,40 MB/s, máximo de 4,00 MB/s e p95 de confirmação entre 7,67 s e 14,36 s. Os três hashes bateram. Nenhum FLOOD registrado. Cloudflare atingiu 21,45 MB/s em outra rota. Esses dados não isolam latência do servidor, fila local ou perda TCP. Não houve sessão no perfil padrão do PC de testes para repetir o A/B ao vivo.

O upstream XerifeTech-code/xerife-teledisco em 5d97a34 usa GramJS com seis uploads e quatro downloads paralelos. O [PR 5](https://github.com/XerifeTech-code/xerife-teledisco/pull/5) em b8eb1a0 usa 16 e oito, respectivamente, com quatro conexões e distribuição por índice. A inicialização MTProto adicional do PR é específica do pool GramJS. Aqui cada extra já usa SenderPool do grammers. Mantivemos blocos de 512 KiB, quatro conexões e teto global de 24 blocos de upload. O cache de escrita permanece desligado no modo direto.

## Decisões e limites

- O rodízio podia acumular blocos num socket lento. Agora a menor ocupação vence, com desempate circular. Cada vaga é liberada inclusive no descarte da tarefa. Uma falha de transporte deixava todas as extras desativadas. Agora a conexão afetada perde preferência por cinco segundos. A principal é o último recurso. Uma extra só é reconstruída após drenar suas chamadas.
- A cada segundo e pelo menos quatro blocos equivalentes, a janela cresce quatro vagas se a vazão melhorar mais de 3%. Sem esse ganho, recua três quando o tempo médio por bloco aumenta mais de 15%. O controlador abre até duas conexões adicionais por amostra. FLOOD reduz a janela à metade, volta à principal e preserva o maior prazo. GetFile tem pausa compartilhada própria, inclusive para miniaturas.
- O resumo indica quantidade e p95 por posição do pool, p95 de espera por permissão e vaga (inclui pausa), repetições da aplicação e timeouts. A espera anterior ao despacho no JoinSet e retransmissões internas do TCP e grammers não entram nesses contadores.
- O WebDAV alinha os intervalos, começa com duas leituras seriais e depois mantém até quatro blocos ordenados, mais quatro no canal HTTP. Um intervalo de até 512 KiB que cruza fronteira pode buscar ambos em paralelo. O consumidor lento limita a produção. A API que devolve um Vec ainda aloca a saída solicitada.
- Os parâmetros foram explorados no próprio simulador. Uma janela de dois segundos teve regressão em RTT alto. A de um segundo reage mais rapidamente e pode oscilar em rajadas reais. A fila ordenada ainda espera o primeiro bloco atrasado.

## Reprodução em pc-gpu

Executar somente no host confirmado pela RTX 4060, em checkout isolado, sem credenciais. Para os testes Rust, usar diretórios XDG temporários. O caso FUSE precisa de rclone e montagem Linux isolada.

```sh
bash test/vazao.sh
cd src-tauri
cargo test --locked --all-targets -- --nocapture
cargo test --locked --lib hash_300_mib -- --ignored --nocapture
cargo test --locked --lib fuse_substituicao_cancelada -- --ignored
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-targets --target x86_64-pc-windows-gnu -- -D warnings
```

Em host sem Git, passar como argumento ao script o arquivo exportado por `git show bfa14c1:src-tauri/src/telegram/upload.rs`. O script compila a Janela de cada versão com adaptadores de reserva e retorno. São 600 blocos virtuais, nove sementes pareadas, mediana por duração. O p95 é o da execução mediana. O modelo verifica entrega única por índice. Usa fila FIFO por conexão, jitter de até 50% do RTT, dois RTTs de abertura por extra e serviço de 200 ms por bloco salvo indicação. A falha simulada exige nova tentativa imediata uma vez. A pausa simula bloqueio de dois RTTs. Não há pilha TCP, MTProto, envio de bytes, cota nem FLOOD no modelo.

Resultados em MB/s decimais, com p95 em ms entre parênteses, base → candidata.

- RTT 80 ms — 9,278 (1555) → 10,027 (1056).
- RTT 800 ms — 8,098 (1554) → 8,367 (1573).
- RTT 300 ms, segunda conexão a 1200 ms/bloco — 1,428 (23133) → 6,939 (5918). Distribuição de 257/181/112/50 para 196/36/186/182.
- RTT 300 ms, falha de 1% — 4,319 (4217) → 8,631 (2207).
- RTT 800 ms, falha de 3% — 2,822 (4904) → 6,104 (3722).
- RTT 300 ms, serviço compartilhado de 200 ms — 2,613 (2519) → 2,613 (1012).
- RTT 300 ms, pausa em 3% — 8,195 (1879) → 8,969 (1817).
- RTT 250 ms, serviço de 50 ms — 20,866 (447) → 25,906 (463).

O teste Tokio de download compara a barreira de quatro com a fila real, cinco repetições de 66 índices e atrasos de 3/30 ms. Medianas de 343,56 e 319,51 ms, com ordem idêntica. O teste separado de integridade usa PUT e GET WebDAV cifrados com armazenamento em memória, multipart e Range desalinhado. Para rodar na base, inserir apenas os testes de hash e o auxiliar conferir_hash no módulo de testes de webdav.rs.

## Validação pendente

Repetir A/B alternado em Windows e Linux com conta sem Premium já autenticada no PC de teste, mesma origem, DC, rota, modo direto, arquivo e hash. Medir também transferências longas, dois arquivos simultâneos, tempo até o primeiro byte e leituras curtas. Correlacionar as métricas da aplicação com RTT e retransmissões por socket do SO. Conferir esperas 420, recuperação, cancelamento e integridade. Não extrapolar a simulação para o Telegram.

## Verificação no PC com RTX 4060

A base passou nos 43 testes padrão. A candidata passou nos 48 testes padrão e nos dois casos executados separadamente, inclusive cancelamento com FUSE sem cache e preservação do arquivo anterior. O SHA-256 dos 300 MiB foi idêntico na origem e nas leituras de ambas as versões, `719a8b3793fddcc9a853408d090bb107a3b9cdef9da2ceb40c08b4e348876c68`. O Clippy passou em Linux e em compilação cruzada para Windows GNU. O runtime Windows segue sem validação.
