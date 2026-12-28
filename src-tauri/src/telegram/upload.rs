use super::*;
use grammers_mtsender::{AutoSleep, RetryContext, RetryPolicy};
use std::ops::ControlFlow;
use tl::Identifiable;

pub(super) const MAX: usize = 20;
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
    canais: [Canal; CONEXOES],
    partida: bool,
    ate: Instant,
    cautela_ate: Instant,
    bytes: usize,
    anterior: f64,
    latencia: Duration,
    media: Duration,
}

// Estimativa de fila por conexao inspirada em TCP Vegas. O menor ACK inclui
// serializacao e servidor. Nao e uma medicao de RTT TCP.
struct Canal {
    alvo: usize,
    minimo: Duration,
    menor_rodada: Duration,
    amostras: usize,
}
impl Canal {
    fn novo() -> Self {
        Self {
            alvo: 2,
            minimo: Duration::MAX,
            menor_rodada: Duration::MAX,
            amostras: 0,
        }
    }
    fn medir(&mut self, ack: Duration) {
        self.minimo = self.minimo.min(ack);
        self.menor_rodada = self.menor_rodada.min(ack);
        self.amostras += 1;
        // Ajustar uma vez por janela, nao uma vez por ACK em rajada.
        if self.amostras >= self.alvo {
            // O menor tempo da rodada filtra picos isolados de latencia.
            let rodada = self.menor_rodada.as_secs_f64().max(0.000001);
            // Em voo menos os blocos que caberiam no caminho sem fila.
            let fila = self.alvo as f64 * (1. - self.minimo.as_secs_f64() / rodada);
            if fila < 1. {
                // Primeiro sondar uma vaga, depois crescer mais se a fila seguir baixa.
                let passo = if self.alvo > 2 && fila < 0.5 { 2 } else { 1 };
                self.alvo = (self.alvo + passo).min(MAX / 2);
            } else if fila > 1.75 {
                self.alvo = (self.alvo - 1).max(2);
            }
            // Uma mudanca persistente de rota nao deve prender o canal no piso.
            if self.amostras == 2 && fila >= 1. {
                self.minimo = self.minimo.mul_f64(1.125);
            }
            self.menor_rodada = Duration::MAX;
            self.amostras = 0;
        }
    }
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
            canais: std::array::from_fn(|_| Canal::novo()),
            partida: true,
            ate: agora,
            cautela_ate: agora,
            bytes: 0,
            anterior: 0.,
            latencia: Duration::ZERO,
            media: Duration::ZERO,
        }
    }
    fn reservar(&mut self, agora: Instant, grande: bool) -> Option<usize> {
        let total = self.ativos.iter().sum::<usize>();
        if agora < self.ate || total >= self.limite {
            return None;
        }
        if total == 0 && agora.duration_since(self.inicio) > Duration::from_secs(10) {
            self.reiniciar(agora);
        }
        // So antecipar extras em arquivos grandes, nunca na retomada de FLOOD.
        if grande && self.partida {
            self.conexoes = CONEXOES;
            self.limite = 3 * CONEXOES;
            self.partida = false;
        }
        // Desempate circular. Um socket lento deixa de acumular trabalho.
        let disponivel =
            |i: usize| agora >= self.pausa[i] && (!self.renovar[i] || self.ativos[i] == 0);
        let i = (0..self.conexoes)
            .map(|n| (self.proxima + n) % self.conexoes)
            .filter(|&i| disponivel(i) && (self.partida || self.ativos[i] < self.canais[i].alvo))
            .min_by_key(|&i| self.ativos[i])
            .or_else(|| {
                // Todas em recuperacao de transporte. Nunca ignorar o teto local.
                (self.ativos[0] < self.canais[0].alvo && !(0..self.conexoes).any(disponivel))
                    .then_some(0)
            })?;
        self.proxima = i + 1;
        self.ativos[i] += 1;
        Some(i)
    }

    fn reiniciar(&mut self, agora: Instant) {
        self.inicio = agora;
        self.canais = std::array::from_fn(|_| Canal::novo());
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

    fn confirmar(&mut self, i: usize, n: usize, agora: Instant, ack: Duration) {
        if agora < self.ate {
            return;
        }
        if !self.partida && n == UP_PARTE && agora >= self.pausa[i] {
            self.canais[i].medir(ack);
        }
        self.bytes += n;
        self.latencia += ack;
        let tempo = agora.duration_since(self.inicio).as_secs_f64();
        // Apos FLOOD, observar dois segundos por ajuste e reabrir um canal por vez.
        let cautela = agora < self.cautela_ate;
        let intervalo = if cautela { 2. } else { 1. };
        if tempo < intervalo || self.bytes < 4 * UP_PARTE {
            return;
        }
        let taxa = self.bytes as f64 / tempo;
        let media = self.latencia.div_f64(self.bytes as f64 / UP_PARTE as f64);
        // Amostras curtas de vazao oscilam quando confirmacoes chegam juntas.
        // Reduzir fila apenas se tambem subiu o custo por bloco confirmado.
        if self.anterior > 0. && taxa < self.anterior * 1.03 && media > self.media.mul_f64(1.15) {
            self.limite = self.efetivo().saturating_sub(3).max(3.min(self.limite));
        } else if taxa > self.anterior * 1.03 {
            self.limite = if cautela {
                (self.limite + 1).min(MAX / 2)
            } else {
                (self.limite + 2).min(MAX)
            };
        }
        self.conexoes = (self.conexoes + 1).min(CONEXOES);
        self.anterior = taxa;
        self.media = media;
        self.latencia = Duration::ZERO;
        self.bytes = 0;
        self.inicio = agora;
    }
    fn efetivo(&self) -> usize {
        if self.partida {
            return self.limite;
        }
        self.limite
            .min(self.canais[..self.conexoes].iter().map(|c| c.alvo).sum())
    }
    fn recuar(&mut self, seg: u64) {
        let agora = Instant::now();
        let limite = if agora < self.ate {
            self.limite
        } else {
            self.efetivo()
        };
        self.ate = self.ate.max(agora + Duration::from_secs(seg));
        // O prazo de cautela começa ao terminar a maior espera, inclusive
        // quando outras partes em trânsito recebem avisos sobrepostos.
        self.cautela_ate = self.ate + Duration::from_secs(30);
        self.limite = (limite / 2).max(1);
        self.reiniciar(self.ate);
        self.conexoes = 1;
        self.partida = false;
    }
}
pub(super) struct Controle {
    janela: Mutex<Janela>,
    livres: Notify,
    fila: AsyncMutex<()>,
    extras: Mutex<[Option<PoolAtivo>; CONEXOES - 1]>,
    session: Arc<JsonSession>,
    api: i32,
    blocos: Arc<Semaphore>,
}
pub(super) struct Vaga(Arc<Controle>, usize);
impl Vaga {
    pub(super) fn sucesso(&self, n: usize, ack: Duration, stats: &Mutex<Medidas>) {
        self.0
            .janela
            .lock()
            .unwrap()
            .confirmar(self.1, n, Instant::now(), ack);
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
            fila: AsyncMutex::new(()),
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
    pub(super) async fn bloco(
        &self,
        cancel: &AtomicBool,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, String> {
        tokio::select! {
            p = self.blocos.clone().acquire_owned() => p.map_err(|e|e.to_string()),
            _ = cancelar(cancel) => Err("Envio cancelado".into()),
        }
    }

    async fn reservar(self: &Arc<Self>, grande: bool) -> (Vaga, bool) {
        // FIFO entre arquivos e retries. Liberar a fila ANTES da RPC.
        let _vez = self.fila.lock().await;
        loop {
            let livre = self.livres.notified();
            {
                let mut j = self.janela.lock().unwrap();
                if let Some(i) = j.reservar(Instant::now(), grande) {
                    return (Vaga(self.clone(), i), j.renovar[i]);
                }
            }
            tokio::select! {_=livre=>{},_=tokio::time::sleep(Duration::from_millis(100))=>{}}
        }
    }

    pub(super) async fn vaga(
        self: &Arc<Self>,
        principal: &Client,
        cancel: &AtomicBool,
        grande: bool,
    ) -> Result<(Vaga, Client), String> {
        loop {
            let (vaga, renovar) = tokio::select! {
                biased;
                _ = cancelar(cancel) => return Err("Envio cancelado".into()),
                v = self.reservar(grande) => v,
            };
            if vaga.1 == 0 {
                return Ok((vaga, principal.clone()));
            }
            if let Ok(c) = self.extra(vaga.1, renovar) {
                return Ok((vaga, c));
            }
            vaga.falha();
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
async fn cancelar(cancel: &AtomicBool) {
    while !cancel.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(100)).await;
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
    pub(crate) inicio: Option<Instant>,
    primeiro_ack: Option<Duration>,
    pub(super) dreno: Duration,
    pub(super) publicacao: Duration,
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
        if let Some(inicio) = self.inicio.take() {
            self.primeiro_ack = Some(inicio.elapsed());
        }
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
             FLOOD_PREMIUM_WAIT={c}/{d}s fila_p95={fila}ms conexoes_n_p95ms={por_conexao:?} retries={} timeouts={} \
             primeiro_ack={}ms dreno={}ms publicacao={}ms",
            self.bytes,
            t.as_secs_f64(),
            self.bytes as f64 / t.as_secs_f64().max(0.001) / 1e6,
            ms.len(),
            percentil(&ms, 50),
            percentil(&ms, 95),
            self.retries,
            self.timeouts,
            self.primeiro_ack.unwrap_or_default().as_millis(),
            self.dreno.as_millis(),
            self.publicacao.as_millis()
        )
    }
}
#[test]
fn aumenta_limita_e_recua() {
    let mut j = Janela::nova();
    for i in 1..=15 {
        j.confirmar(
            0,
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
    assert_eq!((j.limite, j.conexoes), (MAX / 4, 1));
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
        assert_eq!(j.reservar(t, false), Some(i));
    }
    assert_eq!(j.reservar(t, false), None);
    j.ativos[2] -= 1;
    assert_eq!(j.reservar(t, false), Some(2));
    j.falha(1, t);
    j.ativos[1] -= 1;
    assert_ne!(j.reservar(t + Duration::from_secs(6), false), Some(1));
    let t = t + Duration::from_secs(6);
    j.falha(1, t);
    j.ativos[1] -= 1;
    assert_ne!(j.reservar(t + Duration::from_secs(4), false), Some(1));
    j.ativos[0] -= 1;
    assert_eq!(j.reservar(t + Duration::from_secs(5), false), Some(1));
    assert!(j.renovar[1]);
}

#[test]
fn janela_reduz_fila_sem_ganho_e_respeita_pausa() {
    let mut j = Janela::nova();
    j.confirmar(
        0,
        4 * UP_PARTE,
        j.inicio + Duration::from_secs(1),
        Duration::from_secs(1),
    );
    let limite = j.limite;
    j.confirmar(
        0,
        4 * UP_PARTE,
        j.inicio + Duration::from_secs(1),
        Duration::from_secs(2),
    );
    assert!(j.limite < limite);
    j.recuar(121);
    assert!(j.reservar(j.ate - Duration::from_nanos(1), true).is_none());
    assert_eq!(j.reservar(j.ate, true), Some(0));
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

#[test]
fn partida_e_retomada_crescem_sem_rajadas() {
    let mut j = Janela::nova();
    let t = j.inicio;
    assert_eq!(j.reservar(t, true), Some(0));
    j.ativos[0] = 0;
    assert_eq!(j.limite, 12);
    let ack = Duration::from_millis(200);
    j.confirmar(0, 4 * UP_PARTE, t + Duration::from_secs(1), ack);
    assert_eq!(j.limite, 14);
    j.recuar(60);
    let volta = j.ate;
    j.recuar(1);
    assert_eq!(j.ate, volta);
    assert_eq!(j.cautela_ate, volta + Duration::from_secs(30));
    assert_eq!(j.limite, 2);
    j.confirmar(0, 4 * UP_PARTE, volta + Duration::from_secs(1), ack);
    assert_eq!((j.limite, j.conexoes), (2, 1));
    j.confirmar(0, 4 * UP_PARTE, volta + Duration::from_secs(2), ack);
    assert_eq!((j.limite, j.conexoes), (3, 2));
    for i in 2..=14 {
        j.confirmar(0, i * 8 * UP_PARTE, j.inicio + Duration::from_secs(2), ack);
        assert!(j.limite <= MAX / 2);
    }
    j.confirmar(0, 128 * UP_PARTE, volta + Duration::from_secs(30), ack);
    assert_eq!(j.limite, MAX / 2 + 2);
}

#[test]
fn canais_independentes_reagem_e_reaprendem() {
    let mut j = Janela::nova();
    let t = j.inicio;
    for i in 0..8 {
        assert_eq!(j.reservar(t, true), Some(i % CONEXOES));
    }
    assert_eq!(j.reservar(t, true), None);
    for _ in 0..2 {
        j.confirmar(0, UP_PARTE, t, Duration::from_millis(200));
    }
    assert_eq!(j.canais[0].alvo, 3);
    assert_eq!(j.canais[1].alvo, 2);
    j.confirmar(0, 1, t, Duration::from_millis(1));
    assert_eq!(j.canais[0].minimo, Duration::from_millis(200));
    for _ in 0..3 {
        j.confirmar(0, UP_PARTE, t, Duration::from_secs(1));
    }
    assert_eq!(j.canais[0].alvo, 2);
    for _ in 0..40 {
        j.confirmar(0, UP_PARTE, t, Duration::from_secs(1));
    }
    assert!(j.canais[0].alvo > 2);
    j.ativos.fill(0);
    assert!(j.reservar(t + Duration::from_secs(11), true).is_some());
    assert_eq!(j.canais[0].minimo, Duration::MAX);
}

#[test]
fn recuperacao_nao_fura_limites_nem_flood() {
    let mut j = Janela::nova();
    let t = j.inicio;
    for i in 0..CONEXOES {
        j.falha(i, t);
    }
    assert_eq!(j.reservar(t, true), Some(0));
    assert_eq!(j.reservar(t, true), Some(0));
    assert_eq!(j.reservar(t, true), None);
    j.recuar(90);
    assert_eq!(j.limite, 4);
    j.ativos.fill(0);
    j.confirmar(
        1,
        UP_PARTE,
        t + Duration::from_secs(10),
        Duration::from_secs(1),
    );
    assert_eq!(j.bytes, 0);
    assert_eq!(j.reservar(j.ate - Duration::from_nanos(1), true), None);
    assert_eq!(j.reservar(j.ate, true), Some(0));
    assert_eq!(j.conexoes, 1);
}

#[tokio::test]
async fn cancelar_na_fila_ou_sem_memoria_libera_o_proximo() {
    let c = Arc::new(Controle::novo(Arc::new(JsonSession::nova()), 1));
    let cancel = AtomicBool::new(false);
    let todas = c.blocos.acquire_many(MAX as u32).await.unwrap();
    let espera = c.bloco(&cancel);
    tokio::pin!(espera);
    assert!(futures_util::poll!(&mut espera).is_pending());
    cancel.store(true, Ordering::Release);
    assert!(timeout(Duration::from_secs(2), espera)
        .await
        .unwrap()
        .is_err());
    drop(todas);
    let mut vagas = Vec::new();
    for _ in 0..8 {
        vagas.push(c.reservar(true).await.0);
    }
    let mut primeiro = Box::pin(c.reservar(true));
    let mut segundo = Box::pin(c.reservar(true));
    assert!(futures_util::poll!(&mut primeiro).is_pending());
    assert!(futures_util::poll!(&mut segundo).is_pending());
    drop(primeiro);
    drop(vagas.pop());
    let (v, _) = timeout(Duration::from_secs(1), segundo).await.unwrap();
    assert_eq!(v.1, 3);
    drop(v);
    drop(vagas);
    assert_eq!(c.janela.lock().unwrap().ativos, [0; CONEXOES]);
    assert_eq!(c.blocos.available_permits(), MAX);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quatro_produtores_compartilham_o_mesmo_orcamento() {
    let c = Arc::new(Controle::novo(Arc::new(JsonSession::nova()), 1));
    let mut arquivos = JoinSet::new();
    for _ in 0..4 {
        let c = c.clone();
        arquivos.spawn(async move {
            let cancel = AtomicBool::new(false);
            let mut tarefas = JoinSet::new();
            let m = Arc::new(Mutex::new(Medidas::default()));
            for _ in 0..128 {
                let p = c.bloco(&cancel).await.unwrap();
                let (v, _) = c.reservar(true).await;
                let m = m.clone();
                assert!(c.janela.lock().unwrap().ativos.iter().sum::<usize>() <= MAX);
                tarefas.spawn(async move {
                    let _p = p;
                    tokio::time::sleep(Duration::from_millis(1 + v.1 as u64)).await;
                    v.sucesso(UP_PARTE, Duration::from_millis(5), &m);
                    Ok(UP_PARTE)
                });
            }
            aguardar(&mut tarefas).await.unwrap();
            assert_eq!(m.lock().unwrap().bytes, 128 * UP_PARTE as u64);
        });
    }
    timeout(Duration::from_secs(10), async {
        while let Some(res) = arquivos.join_next().await {
            res.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(c.janela.lock().unwrap().ativos, [0; CONEXOES]);
    assert_eq!(c.blocos.available_permits(), MAX);
}

#[tokio::test]
async fn fila_real_aguarda_o_maior_prazo_antes_de_reabrir() {
    let c = Arc::new(Controle::novo(Arc::new(JsonSession::nova()), 1));
    let (ativa, _) = c.reservar(true).await;
    let t = Instant::now();
    c.janela.lock().unwrap().recuar(1);
    c.janela.lock().unwrap().recuar(0);
    drop(ativa);
    let (primeira, _) = timeout(Duration::from_secs(5), c.reservar(true))
        .await
        .unwrap();
    assert!(t.elapsed() >= Duration::from_secs(1));
    assert_eq!(primeira.1, 0);
    assert_eq!(c.janela.lock().unwrap().conexoes, 1);
}
