"""Cliente da API Olho Vivo (SPTrans).

Detalhe importante: a autenticação é por COOKIE. Você faz um POST em
/Login/Autenticar?token=..., a API responde "true" e devolve um cookie;
as próximas chamadas precisam mandar esse cookie. Por isso usamos requests.Session.
"""
import logging
import time

import requests

log = logging.getLogger(__name__)


class SPTransAuthError(RuntimeError):
    pass


class SPTransClient:
    REAUTH_EVERY_S = 30 * 60

    def __init__(self, token: str, base_url: str, session: requests.Session | None = None, timeout: float = 30.0):
        if not token:
            raise SPTransAuthError("SPTRANS_TOKEN vazio. Preencha o .env.")
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.timeout = timeout
        self._auth_at = 0.0

    def authenticate(self):
        r = self.session.post(f"{self.base_url}/Login/Autenticar", params={"token": self.token}, timeout=self.timeout)
        r.raise_for_status()
        if r.text.strip().lower() != "true":
            raise SPTransAuthError(f"Token recusado pela SPTrans (resposta: {r.text[:50]!r})")
        self._auth_at = time.time()
        log.info("Autenticado na SPTrans")

    def _get(self, path: str, params: dict | None = None, retries: int = 3):
        if time.time() - self._auth_at > self.REAUTH_EVERY_S:
            self.authenticate()
        last = None
        for attempt in range(1, retries + 1):
            try:
                r = self.session.get(f"{self.base_url}{path}", params=params, timeout=self.timeout)
                if r.status_code == 401:
                    log.warning("401 da SPTrans, reautenticando")
                    self.authenticate()
                    continue
                r.raise_for_status()
                return r.json()
            except (requests.RequestException, ValueError) as e:
                last = e
                wait = 2 ** attempt
                log.warning("Erro em %s (tentativa %d/%d): %s. Esperando %ss", path, attempt, retries, e, wait)
                time.sleep(wait)
        raise RuntimeError(f"Falhou {path} após {retries} tentativas: {last}")

    # ---- Endpoints usados no projeto ----
    def search_lines(self, term: str):
        return self._get("/Linha/Buscar", {"termosBusca": term})

    def corridors(self):
        return self._get("/Corredor")

    def stops_by_corridor(self, corridor_code: int):
        return self._get("/Parada/BuscarParadasPorCorredor", {"codigoCorredor": corridor_code})

    def stops_by_line(self, line_code: int):
        return self._get("/Parada/BuscarParadasPorLinha", {"codigoLinha": line_code})

    def positions_by_line(self, line_code: int):
        return self._get("/Posicao/Linha", {"codigoLinha": line_code})

    def positions_all(self):
        """Posição de TODOS os ônibus da cidade numa chamada só (resposta de ~1,3 MB)."""
        return self._get("/Posicao")

    def predictions_by_line(self, line_code: int):
        return self._get("/Previsao/Linha", {"codigoLinha": line_code})
