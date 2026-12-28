use super::*;
use grammers_mtsender::{AutoSleep, RetryContext, RetryPolicy};
use std::ops::ControlFlow;
use tl::Identifiable;

pub(super) const MAX: usize = 24;
const CONEXOES: usize = 4;

// Preserve the library policy for login, downloads and ordinary RPCs.
#[derive(Default)]
pub(super) struct Politica(AutoSleep);
impl RetryPolicy for Politica {
    fn should_retry(&self, c: &RetryContext) -> ControlFlow<(), Duration> {
        if let InvocationError::Rpc(e) = &c.error {
            if e.code == 420
                && matches!(
                    e.caused_by,
                    Some(
                        tl::functions::upload::SaveBigFilePart::CONSTRUCTOR_ID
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
    ativos: usize,
    proxima: usize,
    inicio: Instant,
    ate: Instant,
    bytes: usize,
    anterior: f64,
    falhou: bool,
}
impl Janela {
    fn nova() -> Self {
        let agora = Instant::now();
        Self {
            limite: 6,
            conexoes: 1,
            ativos: 0,
            proxima: 0,
            inicio: agora,
            ate: agora,
            bytes: 0,
            anterior: 0.,
            falhou: false,
        }
    }
    fn confirmar(&mut self, n: usize, agora: Instant) {
        if agora < self.ate {
            return;
        }
        self.bytes += n;
        let tempo = agora.duration_since(self.inicio).as_secs_f64();
        if tempo < 2. || self.bytes < 4 * UP_PARTE {
            return;
        }
        let taxa = self.bytes as f64 / tempo;
        if taxa > self.anterior * 1.03 {
            self.limite = (self.limite + 3).min(MAX);
            if !self.falhou {
                self.conexoes = (self.conexoes + 1).min(CONEXOES);
            }
        } else if taxa < self.anterior * 0.85 {
            self.limite = self.limite.saturating_sub(3).max(3);
            self.conexoes = self.conexoes.saturating_sub(1).max(1);
        }
        self.anterior = taxa;
        self.bytes = 0;
        self.inicio = agora;
    }
    fn recuar(&mut self, seg: u64) {
        self.ate = self.ate.max(Instant::now() + Duration::from_secs(seg));
        self.inicio = self.ate;
        self.bytes = 0;
        self.anterior = 0.;
        self.limite = (self.limite / 2).max(1);
        self.conexoes = 1;
    }
}
pub(super) struct Controle {
    janela: Mutex<Janela>,
    livres: Notify,
    extras: Mutex<Vec<PoolAtivo>>,
    session: Arc<JsonSession>,
    api: i32,
    pub(super) blocos: Arc<Semaphore>,
}
pub(super) struct Vaga(Arc<Controle>);
impl Drop for Vaga {
    fn drop(&mut self) {
        self.0.janela.lock().unwrap().ativos -= 1;
        self.0.livres.notify_waiters();
    }
}
impl Controle {
    pub(super) fn novo(session: Arc<JsonSession>, api: i32) -> Self {
        Self {
            janela: Mutex::new(Janela::nova()),
            livres: Notify::new(),
            extras: Mutex::new(Vec::new()),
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
            .as_millis()
            .div_ceil(1000) as u64
    }
    pub(super) fn falha(&self) {
        let mut j = self.janela.lock().unwrap();
        j.falhou = true;
        j.conexoes = 1;
    }
    pub(super) fn fechar(&self) {
        for p in self.extras.lock().unwrap().drain(..) {
            p.encerrar()
        }
    }
    fn extra(&self, i: usize) -> Result<Client, String> {
        let mut pools = self.extras.lock().unwrap();
        while pools.len() < i {
            let copia = JsonSession::importar_json(&self.session.exportar_json()?)?;
            pools.push(PoolAtivo::iniciar(
                &Arc::new(copia),
                self.api,
                &Arc::new(Notify::new()),
            ));
        }
        Ok(pools[i - 1].client.clone())
    }
    pub(super) async fn vaga(
        self: &Arc<Self>,
        principal: &Client,
        cancel: &AtomicBool,
    ) -> Result<(Vaga, Client, bool), String> {
        loop {
            if cancel.load(Ordering::Acquire) {
                return Err("Envio cancelado".into());
            }
            let livre = self.livres.notified();
            let indice = {
                let mut j = self.janela.lock().unwrap();
                if j.ativos < j.limite && Instant::now() >= j.ate {
                    j.ativos += 1;
                    let i = j.proxima % j.conexoes;
                    j.proxima = j.proxima.wrapping_add(1);
                    Some(i)
                } else {
                    None
                }
            };
            if let Some(i) = indice {
                let vaga = Vaga(self.clone());
                if i > 0 {
                    if let Ok(c) = self.extra(i) {
                        return Ok((vaga, c, true));
                    }
                    self.falha();
                }
                return Ok((vaga, principal.clone(), false));
            }
            tokio::select! {_=livre=>{},_=tokio::time::sleep(Duration::from_millis(100))=>{}}
        }
    }
    pub(super) fn sucesso(&self, n: usize) {
        self.janela.lock().unwrap().confirmar(n, Instant::now())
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
    pub(crate) ms: Vec<u64>,
    pub(crate) bytes: u64,
    flood: [(u64, u64); 2],
}
impl Medidas {
    pub(crate) fn resumo(&mut self, t: Duration) -> String {
        self.ms.sort_unstable();
        let p = |n: usize| {
            self.ms
                .get((self.ms.len() * n).div_ceil(100).saturating_sub(1))
                .copied()
                .unwrap_or_default()
        };
        let [(a, b), (c, d)] = self.flood;
        format!("Upload {} B {:.3}s {:.2} MB/s n={} p50={}ms p95={}ms FLOOD_WAIT={a}/{b}s FLOOD_PREMIUM_WAIT={c}/{d}s",self.bytes,t.as_secs_f64(),self.bytes as f64/t.as_secs_f64().max(0.001)/1e6,self.ms.len(),p(50),p(95))
    }
}
#[test]
fn aumenta_limita_e_recua() {
    let mut j = Janela::nova();
    for i in 1..=15 {
        j.confirmar(i * i * UP_PARTE * 4, j.inicio + Duration::from_secs(2));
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
        let ctx = RetryContext {
            fail_count: std::num::NonZeroU32::MIN,
            slept_so_far: Duration::ZERO,
            error: InvocationError::Rpc(erro),
        };
        assert!(Politica::default().should_retry(&ctx).is_break());
    }
    assert_eq!(stats.lock().unwrap().flood, [(1, 2), (1, 95)]);
    assert!(ctrl.espera() >= 94);
}
