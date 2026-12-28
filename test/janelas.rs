// Incluido por janelas.sh junto ao codigo de producao da respectiva versao.
// Tempo virtual em ms. Filas FIFO no acesso compartilhado e em cada socket.
// Os produtores dividem a oferta em rodizio. Acordar tarefas Tokio, cifrar e
// publicar SendMedia ficam fora deste modelo.
use std::{cmp::Reverse, collections::BinaryHeap};

#[derive(Clone, Copy)]
struct Rede {
    rtt: u64,
    servico: [u64; 4],
    comum: u64,
    abertura: u64,
    pausa: u64,
    variavel: bool,
    arquivos: usize,
    partes: usize,
}

fn amostra(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn simular(r: Rede, seed: u64) -> [u64; 8] {
    let mut j = Janela::nova();
    let inicio = j.inicio;
    let mut rota = 0;
    let mut livre = [0; 4];
    let mut conectado = [true, false, false, false];
    let mut eventos = BinaryHeap::new();
    let mut ms = 0;
    let mut acks = Vec::new();
    let mut ocupacao = Vec::new();
    let total = r.arquivos * r.partes;
    let mut recebido = vec![false; total];
    let mut fim = vec![0; r.arquivos];
    let mut n = 0;
    let mut primeiro = 0;
    let mut ultimo = 0;
    #[cfg(any(atual, partida))]
    let grande = r.partes > 20;
    #[cfg(partida)]
    if grande {
        j.conexoes = CONEXOES;
        j.limite = 8;
    }
    while acks.len() < total {
        while n < total {
            let agora = inicio + Duration::from_millis(ms);
            #[cfg(atual)]
            let vaga = j.reservar(agora, grande);
            #[cfg(not(atual))]
            let vaga = j.reservar(agora);
            let Some(i) = vaga else { break };
            assert!(i < CONEXOES && eventos.len() < MAX);
            let x = amostra(seed << 32 | n as u64);
            let fase = if r.variavel { (n * 6 / total) % 3 } else { 0 };
            let comum = if fase == 1 { r.comum * 4 } else { r.comum };
            let servico = if fase == 2 && i == 2 {
                5 * r.servico[i]
            } else {
                r.servico[i]
            };
            if !conectado[i] {
                livre[i] = ms + r.abertura * r.rtt;
                conectado[i] = true;
            }
            // Variacao de +/- 25% no servico e de ate 50% no RTT.
            rota = rota.max(ms) + comum;
            livre[i] = livre[i].max(rota) + servico * (75 + x % 51) / 100;
            if (x >> 16) % 1000 < r.pausa {
                livre[i] += 2 * r.rtt + (x >> 48) % 1500;
            }
            let t = livre[i] + r.rtt + (x >> 32) % (r.rtt / 2 + 1);
            eventos.push(Reverse((t, ms, n, i)));
            ocupacao.push(eventos.len());
            ultimo = ms;
            n += 1;
        }
        let Reverse((t, envio, k, i)) = eventos.pop().unwrap();
        ms = t;
        let ack = Duration::from_millis(ms - envio);
        if acks.is_empty() {
            primeiro = t;
        }
        assert!(!std::mem::replace(&mut recebido[k], true));
        fim[k % r.arquivos] = ms;
        acks.push(ms - envio);
        let agora = inicio + Duration::from_millis(ms);
        #[cfg(atual)]
        j.confirmar(i, UP_PARTE, agora, ack);
        #[cfg(not(atual))]
        j.confirmar(UP_PARTE, agora, ack);
        j.ativos[i] -= 1;
    }
    assert!(recebido.iter().all(|&ok| ok) && j.ativos == [0; 4]);
    acks.sort_unstable();
    ocupacao.sort_unstable();
    [
        total as u64 * UP_PARTE as u64 / ms,
        acks[(total - 1) / 2],
        acks[(total * 95).div_ceil(100) - 1],
        primeiro,
        ms - ultimo,
        ocupacao[total / 2] as u64,
        ms - fim.iter().min().unwrap(),
        ms,
    ]
}

fn main() {
    let normal = Rede {
        rtt: 165,
        servico: [380; 4],
        comum: 0,
        abertura: 2,
        pausa: 0,
        variavel: false,
        arquivos: 1,
        partes: 600,
    };
    println!("cenario kB/s p50 p95 inicio dreno ativos diferenca_fins total_ms");
    for (nome, r) in [
        ("uniforme", normal),
        (
            "misto",
            Rede {
                servico: [250, 420, 290, 760],
                pausa: 35,
                ..normal
            },
        ),
        (
            "curto",
            Rede {
                partes: 12,
                ..normal
            },
        ),
        (
            "medio",
            Rede {
                partes: 64,
                ..normal
            },
        ),
        (
            "abertura",
            Rede {
                rtt: 450,
                abertura: 6,
                partes: 90,
                ..normal
            },
        ),
        (
            "compartilhado",
            Rede {
                comum: 115,
                servico: [0; 4],
                ..normal
            },
        ),
        (
            "estreito",
            Rede {
                comum: 475,
                servico: [0; 4],
                ..normal
            },
        ),
        (
            "satelite",
            Rede {
                rtt: 950,
                servico: [150; 4],
                ..normal
            },
        ),
        (
            "rapido",
            Rede {
                rtt: 120,
                servico: [35; 4],
                ..normal
            },
        ),
        (
            "assimetrico",
            Rede {
                servico: [85, 475, 1150, 240],
                ..normal
            },
        ),
        (
            "variavel",
            Rede {
                servico: [180; 4],
                comum: 60,
                variavel: true,
                partes: 3600,
                ..normal
            },
        ),
        (
            "longo",
            Rede {
                pausa: 40,
                partes: 3600,
                ..normal
            },
        ),
        (
            "duplo",
            Rede {
                arquivos: 2,
                pausa: 25,
                ..normal
            },
        ),
        (
            "quatro",
            Rede {
                arquivos: 4,
                comum: 150,
                servico: [80; 4],
                pausa: 10,
                ..normal
            },
        ),
    ] {
        let resultados = (1..=31).map(|s| simular(r, s)).collect::<Vec<_>>();
        print!("{nome}");
        for i in 0..8 {
            let mut valores = resultados.iter().map(|v| v[i]).collect::<Vec<_>>();
            valores.sort_unstable();
            print!(" {}", valores[15]);
        }
        println!();
    }

    // Perfis independentes dos exemplos acima. Mesmas redes e partes nas tres versoes.
    for id in 1..=512u64 {
        let valor = |k| amostra((id << 32) + k);
        let r = Rede {
            rtt: 40 + valor(0) % 940,
            servico: std::array::from_fn(|i| 30 + valor(1 + i as u64) % 640),
            comum: if id % 2 == 0 { valor(5) % 250 } else { 0 },
            abertura: valor(6) % 6,
            pausa: valor(7) % 60,
            variavel: id % 3 == 0,
            arquivos: 1 + (valor(8) % 4) as usize,
            partes: 60 + (valor(9) % 1500) as usize,
        };
        let mut runs = (100..107).map(|seed| simular(r, seed)).collect::<Vec<_>>();
        runs.sort_unstable();
        println!("perfil {id} {} {} {}", runs[3][0], runs[3][1], runs[3][2]);
    }
}
