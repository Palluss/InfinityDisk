use super::*;
use grammers_mtsender::{AutoSleep, RetryContext, RetryPolicy};
use std::ops::ControlFlow;
use tl::Identifiable;

pub(super) const MAX: usize = 24;
const CONEXOES: usize = 4;

// FLOOD de transferencia e tratado fora do timeout da RPC.
#[derive(Default)]
pub(super) struct Politica(AutoSleep);
impl RetryPolicy for Politica {
    fn should_retry(&self, c: &RetryContext) -> ControlFlow<(), Duration> {
        if let InvocationError::Rpc(e) = &c.error {
            if e.code == 420
                && matches!(
                    e.caused_by,
                    Some(
                        tl::functions::upload::GetFile::CONSTRUCTOR_ID
                            | tl::functions::upload::SaveBigFilePart::CONSTRUCTOR_ID
                            | tl::functions::upload::SaveFilePart::CONSTRUCTOR_ID
                            | tl::functions::messages::SendMedia::CONSTRUCTOR_ID
                    )
                )
            {
                return ControlFlow::Break(());
            }
        }
        self.0.should_retry(c)
    }
}

struct Janela {
    limite: usize,
    conexoes: usize,
    ativos: [usize; CONEXOES],
    pausa: [Instant; CONEXOES],
    renovar: [bool; CONEXOES],
    proxima: usize,
    inicio: Instant,
    ate: Instant,
    bytes: usize,
    anterior: f64,
    latencia: Duration,
    media: Duration,
}
impl Janela {
    fn nova() -> Self {
        let agora = Instant::now();
        Self {
            limite: 6,
            conexoes: 1,
            ativos: [0; CONEXOES],
            pausa: [agora; CONEXOES],
            renovar: [false; CONEXOES],
            proxima: 0,
            inicio: agora,
            ate: agora,
            bytes: 0,
            anterior: 0.,
            latencia: Duration::ZERO,
            media: Duration::ZERO,
        }
    }
    fn reservar(&mut self, agora: Instant) -> Option<usize> {
        let total = self.ativos.iter().sum::<usize>();
        if agora < self.ate || total >= self.limite {
            return None;
        }
        // Desempate circular. Um socket lento deixa de acumular trabalho.
        let i = (0..self.conexoes)
            .map(|n| (self.proxima + n) % self.conexoes)
            .filter(|&i| agora >= self.pausa[i] && (!self.renovar[i] || self.ativos[i] == 0))
            .min_by_key(|&i| self.ativos[i])
            .unwrap_or(0);
        if total == 0 && agora.duration_since(self.inicio) > Duration::from_secs(10) {
            self.reiniciar(agora);
        }
        self.proxima = i + 1;
        self.ativos[i] += 1;
        Some(i)
    }

    fn reiniciar(&mut self, agora: Instant) {
        self.inicio = agora;
        self.bytes = 0;
        self.anterior = 0.;
        self.latencia = Duration::ZERO;
        self.media = Duration::ZERO;
    }

    fn falha(&mut self, i: usize, agora: Instant) {
        self.pausa[i] = agora + Duration::from_secs(5);
        if i != 0 {
            self.renovar[i] = true;
        }
    }

    fn confirmar(&mut self, n: usize, agora: Instant, ack: Duration) {
        if agora < self.ate {
            return;
        }
        self.bytes += n;
        self.latencia += ack;
        let tempo = agora.duration_since(self.inicio).as_secs_f64();
        if tempo < 1. || self.bytes < 4 * UP_PARTE {
            return;
        }
        let taxa = self.bytes as f64 / tempo;
        let media = self.latencia.div_f64(self.bytes as f64 / UP_PARTE as f64);
        // Amostras curtas de vazao oscilam quando confirmacoes chegam juntas.
        // Reduzir fila apenas se tambem subiu o custo por bloco confirmado.
        if self.anterior > 0. && taxa < self.anterior * 1.03 && media > self.media.mul_f64(1.15) {
            self.limite = self.limite.saturating_sub(3).max(3);
        } else if taxa > self.anterior * 1.03 {
            self.limite = (self.limite + 4).min(MAX);
        }
        self.conexoes = (self.conexoes + 2).min(CONEXOES);
        self.anterior = taxa;
        self.media = media;
        self.latencia = Duration::ZERO;
        self.bytes = 0;
        self.inicio = agora;
    }
    fn recuar(&mut self, seg: u64) {
        self.ate = self.ate.max(Instant::now() + Duration::from_secs(seg));
        self.reiniciar(self.ate);
        self.limite = (self.limite / 2).max(1);
        self.conexoes = 1;
    }
}
pub(super) struct Controle {
    janela: Mutex<Janela>,
    livres: Notify,
    extras: Mutex<[Option<PoolAtivo>; CONEXOES - 1]>,
    session: Arc<JsonSession>,
    api: i32,
    pub(super) blocos: Arc<Semaphore>,
}
pub(super) struct Vaga(Arc<Controle>, usize);
impl Vaga {
    pub(super) fn sucesso(&self, n: usize, ack: Duration, stats: &Mutex<Medidas>) {
        self.0
            .janela
            .lock()
            .unwrap()
            .confirmar(n, Instant::now(), ack);
        stats.lock().unwrap().confirmou(self.1, n, ack);
    }
    pub(super) fn falha(&self) {
        self.0.janela.lock().unwrap().falha(self.1, Instant::now());
    }
}
impl Drop for Vaga {
    fn drop(&mut self) {
        self.0.janela.lock().unwrap().ativos[self.1] -= 1;
        self.0.livres.notify_waiters();
    }
}
impl Controle {
    pub(super) fn novo(session: Arc<JsonSession>, api: i32) -> Self {
        Self {
            janela: Mutex::new(Janela::nova()),
            livres: Notify::new(),
            extras: Mutex::default(),
            session,
            api,
            blocos: Arc::new(Semaphore::new(MAX)),
        }
    }
    pub(super) fn espera(&self) -> u64 {
        self.janela
            .lock()
            .unwrap()
            .ate
            .saturating_duration_since(Instant::now())
            .as_nanos()
            .div_ceil(1_000_000_000) as u64
    }
    pub(super) fn fechar(&self) {
        for p in self
            .extras
            .lock()
            .unwrap()
            .iter_mut()
            .filter_map(Option::take)
        {
            p.encerrar()
        }
    }
    fn extra(&self, i: usize, renovar: bool) -> Result<Client, String> {
        let mut pools = self.extras.lock().unwrap();
        let slot = &mut pools[i - 1];
        // A reserva de renovacao so ocorre depois de drenar as demais RPCs.
        if renovar {
            self.janela.lock().unwrap().renovar[i] = false;
            if let Some(p) = slot.take() {
                p.encerrar();
            }
        }
        if let Some(p) = slot {
            return Ok(p.client.clone());
        }
        let copia = JsonSession::importar_json(&self.session.exportar_json()?)?;
        let p = PoolAtivo::iniciar(&Arc::new(copia), self.api, &Arc::new(Notify::new()));
        let client = p.client.clone();
        *slot = Some(p);
        Ok(client)
    }
    pub(super) async fn vaga(
        self: &Arc<Self>,
        principal: &Client,
        cancel: &AtomicBool,
    ) -> Result<(Vaga, Client), String> {
        loop {
            if cancel.load(Ordering::Acquire) {
                return Err("Envio cancelado".into());
            }
            let livre = self.livres.notified();
            let indice = {
                let mut j = self.janela.lock().unwrap();
                j.reservar(Instant::now()).map(|i| (i, j.renovar[i]))
            };
            if let Some((i, renovar)) = indice {
                let vaga = Vaga(self.clone(), i);
                if i == 0 {
                    return Ok((vaga, principal.clone()));
                }
                if let Ok(c) = self.extra(i, renovar) {
                    return Ok((vaga, c));
                }
                vaga.falha();
                continue;
            }
            tokio::select! {_=livre=>{},_=tokio::time::sleep(Duration::from_millis(100))=>{}}
        }
    }

    pub(super) fn flood(&self, e: &grammers_mtsender::RpcError, stats: &Mutex<Medidas>) {
        let seg = u64::from(e.value.unwrap_or(2));
        self.janela.lock().unwrap().recuar(seg);
        let mut m = stats.lock().unwrap();
        let i = usize::from(e.name == "FLOOD_PREMIUM_WAIT");
        m.flood[i].0 += 1;
        m.flood[i].1 += seg;
    }
}
impl Drop for Controle {
    fn drop(&mut self) {
        self.fechar()
    }
}
#[derive(Default)]
pub(crate) struct Medidas {
    ms: [Vec<u64>; CONEXOES],
    fila: Vec<u64>,
    retries: usize,
    timeouts: usize,
    pub(crate) bytes: u64,
    flood: [(u64, u64); 2],
}
impl Medidas {
    pub(super) fn tentativa(&mut self, fila: Duration, repetida: bool) {
        self.fila.push(fila.as_millis() as u64);
        self.retries += usize::from(repetida);
    }
    fn confirmou(&mut self, i: usize, n: usize, ack: Duration) {
        self.bytes += n as u64;
        self.ms[i].push(ack.as_millis() as u64);
    }
    pub(super) fn timeout(&mut self) {
        self.timeouts += 1;
    }
    pub(crate) fn resumo(&mut self, t: Duration) -> String {
        fn percentil(ms: &[u64], n: usize) -> u64 {
            ms.get((ms.len() * n).div_ceil(100).saturating_sub(1))
                .copied()
                .unwrap_or_default()
        }
        self.fila.sort_unstable();
        let mut ms: Vec<_> = self.ms.iter().flatten().copied().collect();
        ms.sort_unstable();
        let por_conexao = self.ms.each_mut().map(|tempos| {
            tempos.sort_unstable();
            (tempos.len(), percentil(tempos, 95))
        });
        let fila = percentil(&self.fila, 95);
        let [(a, b), (c, d)] = self.flood;
        format!(
            "Upload {} B {:.3}s {:.2} MB/s n={} p50={}ms p95={}ms FLOOD_WAIT={a}/{b}s \
             FLOOD_PREMIUM_WAIT={c}/{d}s fila_p95={fila}ms conexoes_n_p95ms={por_conexao:?} retries={} timeouts={}",
            self.bytes,
            t.as_secs_f64(),
            self.bytes as f64 / t.as_secs_f64().max(0.001) / 1e6,
            ms.len(),
            percentil(&ms, 50),
            percentil(&ms, 95),
            self.retries,
            self.timeouts
        )
    }
}
#[test]
fn aumenta_limita_e_recua() {
    let mut j = Janela::nova();
    for i in 1..=15 {
        j.confirmar(
            i * i * UP_PARTE * 4,
            j.inicio + Duration::from_secs(2),
            Duration::from_secs(1),
        );
        assert!(j.limite <= MAX && j.conexoes <= CONEXOES);
    }
    assert_eq!((j.limite, j.conexoes), (MAX, 4));
    let t = Instant::now();
    j.recuar(125);
    j.recuar(1);
    assert!(j.ate >= t + Duration::from_secs(125));
    assert_eq!((j.limite, j.conexoes), (6, 1));
}

pub(super) async fn aguardar(voando: &mut JoinSet<Result<usize, String>>) -> Result<(), String> {
    while let Some(res) = voando.join_next().await {
        res.map_err(|e| format!("Task de envio falhou: {e}"))??;
    }
    Ok(())
}

#[tokio::test]
async fn confirmacoes_fora_de_ordem() {
    let mut tarefas = JoinSet::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut liberadores = Vec::new();
    for parte in 0..3 {
        let (liberar, aguardar) = tokio::sync::oneshot::channel::<()>();
        liberadores.push(liberar);
        let tx = tx.clone();
        tarefas.spawn(async move {
            aguardar.await.unwrap();
            tx.send(parte).unwrap();
            Ok(UP_PARTE)
        });
    }
    for parte in [2, 1, 0] {
        liberadores.pop().unwrap().send(()).unwrap();
        assert_eq!(rx.recv().await, Some(parte));
    }
    aguardar(&mut tarefas).await.unwrap();
    tarefas.spawn(async { Err("Parte recusada".into()) });
    assert!(aguardar(&mut tarefas).await.is_err());
}
#[test]
fn espera_separada_sem_autosleep() {
    let ctrl = Controle::novo(Arc::new(JsonSession::nova()), 1);
    let stats = Mutex::new(Medidas::default());
    for (nome, duracao) in [("FLOOD_WAIT", 2), ("FLOOD_PREMIUM_WAIT", 95)] {
        let erro = grammers_mtsender::RpcError {
            code: 420,
            value: Some(duracao),
            name: nome.into(),
            caused_by: Some(tl::functions::upload::SaveFilePart::CONSTRUCTOR_ID),
        };
        ctrl.flood(&erro, &stats);
        let mut ctx = RetryContext {
            fail_count: std::num::NonZeroU32::MIN,
            slept_so_far: Duration::ZERO,
            error: InvocationError::Rpc(erro),
        };
        assert!(Politica::default().should_retry(&ctx).is_break());
        if let InvocationError::Rpc(e) = &mut ctx.error {
            e.caused_by = Some(tl::functions::upload::GetFile::CONSTRUCTOR_ID);
        }
        assert!(Politica::default().should_retry(&ctx).is_break());
    }
    assert_eq!(stats.lock().unwrap().flood, [(1, 2), (1, 95)]);
    assert!(ctrl.espera() >= 94);
}

#[test]
fn distribui_por_ocupacao_e_recupera_sem_interromper() {
    let mut j = Janela::nova();
    j.conexoes = 3;
    let t = j.inicio;
    for i in [0, 1, 2, 0, 1, 2] {
        assert_eq!(j.reservar(t), Some(i));
    }
    assert_eq!(j.reservar(t), None);
    j.ativos[2] -= 1;
    assert_eq!(j.reservar(t), Some(2));
    j.falha(1, t);
    j.ativos[1] -= 1;
    assert_ne!(j.reservar(t + Duration::from_secs(6)), Some(1));
    let t = t + Duration::from_secs(6);
    j.falha(1, t);
    j.ativos[1] -= 1;
    assert_ne!(j.reservar(t + Duration::from_secs(4)), Some(1));
    j.ativos[0] -= 1;
    assert_eq!(j.reservar(t + Duration::from_secs(5)), Some(1));
    assert!(j.renovar[1]);
}

#[test]
fn janela_reduz_fila_sem_ganho_e_respeita_pausa() {
    let mut j = Janela::nova();
    j.confirmar(
        4 * UP_PARTE,
        j.inicio + Duration::from_secs(1),
        Duration::from_secs(1),
    );
    let limite = j.limite;
    j.confirmar(
        4 * UP_PARTE,
        j.inicio + Duration::from_secs(1),
        Duration::from_secs(2),
    );
    assert!(j.limite < limite);
    j.recuar(121);
    assert!(j.reservar(j.ate - Duration::from_nanos(1)).is_none());
    assert_eq!(j.reservar(j.ate), Some(0));
}

#[test]
fn resumo_separa_fila_e_ack_por_conexao() {
    let mut m = Medidas::default();
    m.tentativa(Duration::from_millis(10), false);
    m.timeout();
    m.tentativa(Duration::from_millis(80), true);
    m.confirmou(1, UP_PARTE, Duration::from_millis(30));
    let resumo = m.resumo(Duration::from_secs(1));
    assert!(resumo.contains("n=1 p50=30ms p95=30ms"));
    assert!(resumo.contains("fila_p95=80ms conexoes_n_p95ms=[(0, 0), (1, 30)"));
    assert!(resumo.contains("retries=1 timeouts=1"));
}
