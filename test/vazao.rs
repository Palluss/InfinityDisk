// Cada socket serializa os blocos em FIFO. A confirmacao pode chegar fora de ordem.
// A perda modela uma tentativa recusada, nao a retransmissao interna do TCP.
fn simular(
    servico: [u64; 4],
    rtt: u64,
    perda: u64,
    comum: u64,
    pausa: u64,
    seed: u64,
) -> (u64, u64, [usize; 4]) {
    use std::cmp::Reverse;
    use std::collections::{BinaryHeap, VecDeque};
    let mut janela = Janela::nova();
    let inicio = janela.inicio;
    let mut rota = 0;
    let mut livre = [0; 4];
    let mut conectado = [true, false, false, false];
    let mut contagem = [0; 4];
    let mut pendentes = (0..600_u64).map(|n| (n, false)).collect::<VecDeque<_>>();
    let mut eventos = BinaryHeap::new();
    let mut ms = 0;
    let mut acks = Vec::new();
    let mut recebido = [false; 600];
    while acks.len() < 600 {
        while let Some(&(n, retry)) = pendentes.front() {
            let Some(i) = janela.despachar(inicio + Duration::from_millis(ms)) else {
                break;
            };
            pendentes.pop_front();
            assert!(eventos.len() < MAX);
            let x = (n + seed * 601).wrapping_mul(0x9e3779b97f4a7c15);
            rota = rota.max(ms) + comum;
            // Duas viagens adicionais ao abrir/reabrir um socket extra.
            if !conectado[i] {
                livre[i] = livre[i].max(ms + 2 * rtt);
                conectado[i] = true;
            }
            livre[i] = livre[i].max(rota) + servico[i];
            // Bloqueio FIFO por recuperacao simulada de segmento, sem falhar a RPC.
            if (x >> 40) % 1000 < pausa {
                livre[i] += 2 * rtt;
            }
            let fim = livre[i] + rtt + (x >> 32) % (1 + rtt / 2);
            let erro = !retry && (x >> 16) % 1000 < perda;
            eventos.push(Reverse((fim, ms, n, i, erro)));
        }
        let Reverse((fim, envio, n, i, erro)) = eventos.pop().unwrap();
        ms = fim;
        let ack = ms - envio;
        janela.retorno(
            i,
            inicio + Duration::from_millis(ms),
            Duration::from_millis(ack),
            erro,
        );
        if erro {
            conectado[i] = i == 0;
            pendentes.push_front((n, true));
        } else {
            assert!(!std::mem::replace(&mut recebido[n as usize], true));
            contagem[i] += 1;
            acks.push(ack);
        }
    }
    assert!(recebido.into_iter().all(|ok| ok));
    acks.sort_unstable();
    (ms, acks[569], contagem)
}

fn main() {
    for (servico, rtt, perda, comum, pausa) in [
        ([200; 4], 80, 0, 0, 0),
        ([200; 4], 800, 0, 0, 0),
        ([200, 1200, 200, 200], 300, 0, 0, 0),
        ([200; 4], 300, 10, 0, 0),
        ([200; 4], 800, 30, 0, 0),
        ([0; 4], 300, 0, 200, 0),
        ([200; 4], 300, 0, 0, 30),
        ([50; 4], 250, 0, 0, 0),
    ] {
        let mut runs = (1..=9)
            .map(|s| simular(servico, rtt, perda, comum, pausa, s))
            .collect::<Vec<_>>();
        runs.sort_unstable();
        let (ms, p95, sockets) = runs[4];
        println!("{servico:?} comum={comum} RTT={rtt} pausa={pausa}/1000 perda={perda}/1000 {ms}ms {:.3} MB/s p95={p95}ms {sockets:?}", 314572.8 / ms as f64);
    }
}
