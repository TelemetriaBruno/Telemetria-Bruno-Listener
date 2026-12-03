"""
Checagem do estado mantido em segundo plano (03/12/2026).

Um 503 do PostgREST subindo (restart diario do apt, volta do RDS) desligava o
estado mantido ate o restart seguinte, e cada mensagem virava uma linha. Agora
so resposta definitiva do banco desliga; o resto e tentado de novo.

Rodar a partir da raiz do Listener:  python -m unittest discover -s tests -t .
"""

import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import requests

from app.application.held_states import HeldStates
from app.application.hold_activation import activate_hold_when_ready
from app.application.ingest_telemetry import IngestTelemetry
from app.infrastructure.supabase import SupabaseTelemetryRepository
from tests.captura_log import Logs
from tests.test_estado_mantido import Banco, Maquinas, evento


class Resposta:
    def __init__(self, status, texto=""):
        self.status_code = status
        self.text = texto
        self.headers = {}

    def json(self):
        return {}


class Sessao:
    """requests.Session de mentira: devolve (ou levanta) o que foi roteirizado."""

    def __init__(self, get, patch=None):
        self._get = get
        self._patch = patch
        self.patches = 0

    def get(self, *_a, **_k):
        if isinstance(self._get, Exception):
            raise self._get
        return self._get

    def patch(self, *_a, **_k):
        self.patches += 1
        if isinstance(self._patch, Exception):
            raise self._patch
        return self._patch


def repo(get, patch=None):
    settings = SimpleNamespace(rest_url="http://127.0.0.1:3000", http_timeout=1.0)
    return SupabaseTelemetryRepository(settings, Sessao(get, patch))


class SupportsHold(unittest.TestCase):
    def test_banco_fora_ainda_nao_sabe(self):
        self.assertIsNone(repo(requests.ConnectionError("recusada")).supports_hold())

    def test_postgrest_subindo_503_ainda_nao_sabe(self):
        # o caso real de 02/12 e 03/12: PGRST002 com o schema cache vazio
        self.assertIsNone(repo(Resposta(503, "PGRST002")).supports_hold())

    def test_sem_colunas_e_definitivo(self):
        self.assertIs(repo(Resposta(400, "column telemetry.held_until does not exist")).supports_hold(), False)

    def test_colunas_e_permissao(self):
        self.assertIs(repo(Resposta(200), Resposta(204)).supports_hold(), True)

    def test_sem_permissao_e_definitivo(self):
        self.assertIs(repo(Resposta(200), Resposta(403)).supports_hold(), False)

    def test_permissao_com_banco_caindo_ainda_nao_sabe(self):
        self.assertIsNone(repo(Resposta(200), Resposta(502)).supports_hold())
        self.assertIsNone(repo(Resposta(200), requests.ReadTimeout("lento")).supports_hold())


class Ativacao(unittest.TestCase):
    def test_insiste_ate_o_banco_responder(self):
        respostas = iter([None, None, None, True])
        ligou, esperas, logs = [], [], Logs()
        r = activate_hold_when_ready(
            check=lambda: next(respostas), enable=lambda: ligou.append(1),
            log=logs, sleep=esperas.append, waits=(2.0, 5.0, 10.0),
        )
        self.assertIs(r, True)
        self.assertEqual(ligou, [1])
        self.assertEqual(esperas, [2.0, 5.0, 10.0])
        self.assertEqual([c["tentativas"] for _, c in logs.de("estado.ligado")], [4])
        # um aviso so na primeira tentativa adiada, nao um por espera
        self.assertEqual(len(logs.de("estado.verificacao_adiada")), 1)

    def test_espera_para_na_ultima(self):
        respostas = iter([None] * 6 + [True])
        esperas = []
        activate_hold_when_ready(
            check=lambda: next(respostas), enable=lambda: None,
            sleep=esperas.append, waits=(2.0, 30.0),
        )
        self.assertEqual(esperas, [2.0, 30.0, 30.0, 30.0, 30.0, 30.0])

    def test_resposta_definitiva_desliga_sem_insistir(self):
        ligou, esperas, logs = [], [], Logs()
        r = activate_hold_when_ready(
            check=lambda: False, enable=lambda: ligou.append(1), log=logs, sleep=esperas.append,
        )
        self.assertIs(r, False)
        self.assertEqual((ligou, esperas), ([], []))
        self.assertEqual([c["motivo"] for _, c in logs.de("estado.desligado")], ["banco_sem_0026"])

    def test_parada_encerra(self):
        r = activate_hold_when_ready(check=lambda: None, enable=lambda: None, sleep=lambda _s: None, should_stop=lambda: True)
        self.assertIsNone(r)


class LigarComListenerRodando(unittest.TestCase):
    def test_antes_grava_tudo_depois_mantem(self):
        banco = Banco()
        ingest = IngestTelemetry(machines=Maquinas(), telemetry=banco)
        t0 = datetime(2026, 12, 3, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(3):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        self.assertEqual(len(banco.linhas), 3)  # banco ainda sem resposta: toda leitura vira linha

        held = HeldStates(banco, flush_after=timedelta(seconds=10), log=lambda *_a, **_k: None)
        self.assertTrue(ingest.enable_hold(held))
        self.assertFalse(ingest.enable_hold(held))  # liga uma vez so
        for s in range(3, 8):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        # a primeira depois de ligar abre o estado; as quatro seguintes sao mantidas
        self.assertEqual(len(banco.linhas), 4)


if __name__ == "__main__":
    unittest.main()
