"""
Regra do usuario: mensagem repetida NUNCA vira linha. A linha do estado guarda
ate quando o valor durou; so o valor novo ou o topico que parou abrem linha.

Rodar a partir da raiz do Listener:  python -m unittest discover -s tests -t .
"""

import unittest
from datetime import datetime, timedelta, timezone

from app.application.held_states import HeldStates, LastState
from app.application.ingest_telemetry import IngestTelemetry, PersistOutcome
from app.domain.entities import Machine, TelemetryEvent
from app.domain.hold import state_signature
from app.infrastructure.ingest_pipeline import IngestPipeline
from tests.captura_log import Logs

MAQUINA = Machine(id="m-1", machine_code="TITAN BF0999", tenant_id="t-1")
BRT = timezone(timedelta(hours=-3))


class Maquinas:
    def find_by_code(self, code):
        return MAQUINA

    def ensure_by_code(self, code):
        return MAQUINA


class Banco:
    """A tabela telemetry: cada insert e uma linha; extend_hold atualiza a linha."""

    def __init__(self, falha_insert=False):
        self.linhas: dict[int, dict] = {}
        self.updates: list[tuple[int, datetime, int]] = []
        self.falha_insert = falha_insert
        self.falha_leitura = False
        self.leituras = 0
        self._seq = 0

    def insert(self, event):
        if self.falha_insert:
            return None
        self._seq += 1
        self.linhas[self._seq] = {
            "machine_id": event.machine_id,
            "tenant_id": event.tenant_id,
            "category": event.category,
            "received_at": event.received_at,
            "payload": event.payload,
            "held_until": None,
            "repeats": 0,
        }
        return self._seq

    def last_state(self, machine_id, category):
        self.leituras += 1
        if self.falha_leitura:
            raise ConnectionError("banco fora")
        doto = [(l["received_at"], i) for i, l in self.linhas.items()
                if l["machine_id"] == machine_id and l["category"] == category]
        if not doto:
            return None
        _, i = max(doto)
        l = self.linhas[i]
        return LastState(row_id=i, received_at=l["received_at"], held_until=l["held_until"],
                         repeats=l["repeats"], payload=l["payload"], tenant_id=l["tenant_id"])

    def extend_hold(self, row_id, held_until, repeats):
        self.updates.append((row_id, held_until, repeats))
        if row_id not in self.linhas:
            return None
        self.linhas[row_id]["held_until"] = held_until
        self.linhas[row_id]["repeats"] = repeats
        return True

    def em_ordem(self):
        return [self.linhas[i] for i in sorted(self.linhas)]


class Posicoes:
    def __init__(self):
        self.chamadas = 0

    def update_position(self, machine_id, lat, lon, measured_at):
        self.chamadas += 1
        return True


class Relogio:
    def __init__(self, agora):
        self.agora = agora

    def __call__(self):
        return self.agora


def evento(categoria, quando, **campos):
    payload = {"_ts": quando.astimezone(BRT).isoformat(), "HoraData": quando.astimezone(BRT).strftime("%d/%m/%Y - %H:%M:%S")}
    payload.update(campos)
    payload["_raw"] = str(campos) + payload["HoraData"]
    return TelemetryEvent(
        tenant_id="t-1", machine_id="m-1", category=categoria,
        topic=f"TITAN BF0999/{categoria}", qos=1, retain=False,
        received_at=quando, payload=payload,
    )


def montar(banco=None, relogio=None, posicoes=None):
    banco = banco or Banco()
    relogio = relogio or Relogio(datetime(2026, 11, 20, 17, 0, tzinfo=timezone.utc))
    held = HeldStates(banco, flush_after=timedelta(seconds=10), log=lambda *_a, **_k: None, clock=relogio)
    ingest = IngestTelemetry(machines=Maquinas(), telemetry=banco, held=held, positions=posicoes)
    return ingest, banco, held, relogio


class EstadoMantido(unittest.TestCase):
    def test_exemplo_do_usuario_bateria_24v_por_uma_hora_e_queda_para_12v(self):
        # 14:00 local (17:00 UTC) a 24 V, uma leitura por segundo, e às 15:00 cai
        ingest, banco, _, _ = montar()
        inicio = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(3600):
            ingest.persist(evento("Dados Motor Diesel", inicio + timedelta(seconds=s), TensaoBateria=24))
        ingest.persist(evento("Dados Motor Diesel", inicio + timedelta(hours=1), TensaoBateria=12))

        linhas = banco.em_ordem()
        self.assertEqual(len(linhas), 2)  # 3601 leituras, duas linhas
        v24, v12 = linhas
        self.assertEqual(v24["payload"]["TensaoBateria"], 24)
        self.assertEqual(v24["received_at"], inicio)
        # ficou em 24 V até a última leitura de 24 V, e o banco sabe disso
        self.assertEqual(v24["held_until"], inicio + timedelta(seconds=3599))
        self.assertEqual(v24["repeats"], 3599)
        self.assertEqual(v12["payload"]["TensaoBateria"], 12)
        self.assertEqual(v12["received_at"], inicio + timedelta(hours=1))
        self.assertIsNone(v12["held_until"])

    def test_virada_da_hora_nao_abre_linha(self):
        # 24 V das 14:30 às 15:30 (local) e depois 12 V: duas linhas, não três
        ingest, banco, _, _ = montar()
        inicio = datetime(2026, 11, 20, 17, 30, 0, tzinfo=timezone.utc)
        for s in range(3600):
            ingest.persist(evento("Dados Motor Diesel", inicio + timedelta(seconds=s), TensaoBateria=24))
        ingest.persist(evento("Dados Motor Diesel", inicio + timedelta(hours=1), TensaoBateria=12))

        a, b = banco.em_ordem()
        self.assertEqual((a["received_at"], a["held_until"], a["repeats"]),
                         (inicio, inicio + timedelta(seconds=3599), 3599))
        self.assertEqual(b["payload"]["TensaoBateria"], 12)

    def test_parametro_que_nao_muda_por_dias_e_uma_linha_so(self):
        # tópico de rodízio (a cada 26 s) com o mesmo valor por 3 dias
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        n = 3 * 24 * 3600 // 26
        for i in range(n):
            ingest.persist(evento("Dados Parametros Eng1", t0 + timedelta(seconds=26 * i), Kp=1.5, Ki=0.2))
        [linha] = banco.em_ordem()
        self.assertEqual(linha["repeats"], n - 1)

    def test_topico_que_parou_e_voltou_com_o_mesmo_valor_abre_linha(self):
        # tópico rápido (1 s): 40 s calado é silêncio (limite 30 s), 20 s não é
        ingest, banco, _, _ = montar()
        t = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for _ in range(10):
            ingest.persist(evento("Dados1 Maquina", t, Tcc="Ligado"))
            t += timedelta(seconds=1)
        t += timedelta(seconds=19)  # 20 s desde a última
        ingest.persist(evento("Dados1 Maquina", t, Tcc="Ligado"))
        self.assertEqual(len(banco.linhas), 1)
        fim_do_primeiro = t
        t += timedelta(seconds=40)
        ingest.persist(evento("Dados1 Maquina", t, Tcc="Ligado"))
        a, b = banco.em_ordem()
        self.assertEqual(a["held_until"], fim_do_primeiro)  # o silêncio fica visível
        self.assertEqual((b["received_at"], b["repeats"]), (t, 0))

    def test_topico_lento_nao_e_cortado_pelo_proprio_ritmo(self):
        # rodízio de 26 s: atraso de 90 s ainda é o ritmo (limite 5 x 26 = 130 s)
        ingest, banco, _, _ = montar()
        t = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for _ in range(6):
            ingest.persist(evento("Esteiras", t, Esteira1=0))
            t += timedelta(seconds=26)
        ingest.persist(evento("Esteiras", t + timedelta(seconds=64), Esteira1=0))
        self.assertEqual(len(banco.linhas), 1)
        ingest.persist(evento("Esteiras", t + timedelta(seconds=64 + 200), Esteira1=0))
        self.assertEqual(len(banco.linhas), 2)

    def test_hora_do_aparelho_diferente_nao_faz_o_valor_ser_novo(self):
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        a = evento("Dados3 Maquina", t0, H_Motor=1234.5, EstDir="Parada")
        b = evento("Dados3 Maquina", t0 + timedelta(seconds=1), H_Motor=1234.5, EstDir="Parada")
        self.assertNotEqual(a.payload["HoraData"], b.payload["HoraData"])
        self.assertEqual(state_signature(a.payload), state_signature(b.payload))
        c = evento("Dados3 Maquina", t0, H_Motor=1234.6, EstDir="Parada")
        self.assertNotEqual(state_signature(a.payload), state_signature(c.payload))

    def test_retorno_ao_valor_anterior_e_estado_novo(self):
        # 24 → 12 → 24: são três estados, não dois
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for i, v in enumerate([24, 24, 12, 12, 24]):
            ingest.persist(evento("Dados Motor Diesel", t0 + timedelta(seconds=i), TensaoBateria=v))
        self.assertEqual([l["payload"]["TensaoBateria"] for l in banco.em_ordem()], [24, 12, 24])
        self.assertEqual([l["repeats"] for l in banco.em_ordem()], [1, 1, 0])

    def test_topicos_e_maquinas_tem_estados_separados(self):
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for i in range(3):
            ingest.persist(evento("Dados1 Maquina", t0 + timedelta(seconds=i), Tcc="Ligado"))
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=i), EstDir="Parada"))
        self.assertEqual(len(banco.linhas), 2)

    def test_maquina_que_ganha_cliente_abre_linha_para_o_cliente(self):
        import dataclasses
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(3):
            e = evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada")
            ingest.persist(dataclasses.replace(e, tenant_id=None))
        for s in range(3, 6):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        self.assertEqual([l["tenant_id"] for l in banco.em_ordem()], [None, "t-1"])

    def test_alarme_repetido_tambem_nao_vira_linha(self):
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for i in range(30):
            ingest.persist(evento("Alarmes", t0 + timedelta(seconds=i), **{"A-": "9-Rede CAN IHM porta 0 em Falha"}))
        ingest.flush_held(final=True)
        [linha] = banco.em_ordem()
        self.assertEqual(linha["repeats"], 29)

    def test_mantida_nao_regrava_posicao(self):
        posicoes = Posicoes()
        ingest, banco, _, _ = montar(posicoes=posicoes)
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        resultados = [
            ingest.persist_outcome(evento("Dados3 Maquina", t0 + timedelta(seconds=i), Lat=-27.6, Long=-48.6))
            for i in range(5)
        ]
        self.assertEqual(resultados, [PersistOutcome.SAVED] + [PersistOutcome.HELD] * 4)
        self.assertEqual(posicoes.chamadas, 1)

    def test_mantido_ate_vai_ao_banco_a_cada_10s_e_nao_a_cada_leitura(self):
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(31):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        # 30 repetições em 30 s: três atualizações (10 s, 20 s, 30 s), não 30
        self.assertEqual([u[2] for u in banco.updates], [10, 20, 30])

    def test_maquina_que_para_no_meio_do_estado_tem_o_fim_gravado(self):
        relogio = Relogio(datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc))
        ingest, banco, _, _ = montar(relogio=relogio)
        t0 = relogio.agora
        for s in range(15):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        self.assertEqual(banco.linhas[1]["repeats"], 10)  # a última atualização foi aos 10 s
        relogio.agora = t0 + timedelta(seconds=40)  # nada mais chegou
        ingest.flush_held()
        self.assertEqual(banco.linhas[1]["repeats"], 14)
        self.assertEqual(banco.linhas[1]["held_until"], t0 + timedelta(seconds=14))

    def test_linha_apagada_no_banco_faz_a_proxima_mensagem_abrir_outra(self):
        # alguém apagou o período no painel com o estado aberto
        ingest, banco, held, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(5):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        del banco.linhas[1]
        for s in range(5, 40):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        ingest.flush_held(final=True)
        [linha] = banco.em_ordem()
        # aos 10 s a atualização achou a linha apagada: a mensagem dos 10 s abriu outra
        self.assertEqual(linha["received_at"], t0 + timedelta(seconds=10))
        self.assertEqual((linha["held_until"], linha["repeats"]), (t0 + timedelta(seconds=39), 29))
        self.assertEqual(held.open_count, 1)

    def test_leitura_fora_de_ordem_nao_estende_o_estado(self):
        ingest, banco, _, _ = montar()
        t0 = datetime(2026, 11, 20, 17, 0, 10, tzinfo=timezone.utc)
        ingest.persist(evento("Dados3 Maquina", t0, EstDir="Parada"))
        ingest.persist(evento("Dados3 Maquina", t0 - timedelta(seconds=5), EstDir="Parada"))
        self.assertEqual(len(banco.linhas), 2)

    def test_insert_que_falha_nao_abre_estado(self):
        banco = Banco(falha_insert=True)
        ingest, banco, held, _ = montar(banco=banco)
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        self.assertIs(ingest.persist_outcome(evento("Dados3 Maquina", t0, EstDir="Parada")), PersistOutcome.FAILED)
        banco.falha_insert = False
        # a próxima igual tenta gravar de novo, em vez de se achar mantida
        self.assertIs(
            ingest.persist_outcome(evento("Dados3 Maquina", t0 + timedelta(seconds=1), EstDir="Parada")),
            PersistOutcome.SAVED,
        )
        self.assertEqual(held.open_count, 1)

    def test_encerrar_a_esteira_grava_o_estado_aberto(self):
        ingest, banco, _, _ = montar()
        logs = Logs()
        pipeline = IngestPipeline(ingest, log=logs)
        pipeline.start()
        for s in range(5):
            pipeline.submit(
                "TITAN BF0999/Dados3 Maquina",
                b'{"HoraData": "20/11/2026 - 14:00:0%d", "EstDir": "Parada"}' % s,
                1, False,
                received_at=datetime(2026, 11, 20, 17, 0, s, tzinfo=timezone.utc),
            )
        self.assertTrue(pipeline.stop(timeout=10))
        self.assertEqual(len(banco.linhas), 1)
        self.assertEqual(banco.linhas[1]["repeats"], 4)
        # uma gravada e quatro mantidas, contadas no resumo e nao linha a linha
        [(_, resumo)] = logs.de("mqtt.resumo")
        self.assertEqual((resumo["msgs"], resumo["gravadas"], resumo["mantidas"], resumo["falhas"]), (5, 1, 4, 0))

    def test_nao_existe_modo_que_grave_toda_mensagem(self):
        # sem passar a regra explicitamente, ela vale do mesmo jeito
        banco = Banco()
        ingest = IngestTelemetry(machines=Maquinas(), telemetry=banco)
        t0 = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        for s in range(3):
            ingest.persist(evento("Dados3 Maquina", t0 + timedelta(seconds=s), EstDir="Parada"))
        self.assertEqual(len(banco.linhas), 1)


class RetomadaDepoisDeReiniciar(unittest.TestCase):
    """O Listener reiniciou: a memória está vazia, o banco tem a última linha."""

    def banco_com_linha(self, valor, fim):
        banco = Banco()
        inicio = fim - timedelta(minutes=10)
        rid = banco.insert(evento("Dados3 Maquina", inicio, EstDir=valor))
        banco.extend_hold(rid, fim, 600)
        return banco

    def test_mesmo_valor_logo_depois_continua_a_linha_do_banco(self):
        fim = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        banco = self.banco_com_linha("Parada", fim)
        ingest, banco, _, _ = montar(banco=banco)  # memória nova
        for s in range(1, 21):
            self.assertIs(ingest.persist_outcome(evento("Dados3 Maquina", fim + timedelta(seconds=5 + s), EstDir="Parada")),
                          PersistOutcome.HELD)
        ingest.flush_held(final=True)
        [linha] = banco.em_ordem()
        self.assertEqual(linha["repeats"], 620)
        self.assertEqual(banco.leituras, 1)  # o banco é consultado uma vez, não a cada mensagem

    def test_valor_diferente_abre_linha(self):
        fim = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        ingest, banco, _, _ = montar(banco=self.banco_com_linha("Parada", fim))
        ingest.persist(evento("Dados3 Maquina", fim + timedelta(seconds=5), EstDir="Avancando"))
        self.assertEqual(len(banco.linhas), 2)

    def test_topico_parado_ha_muito_tempo_abre_linha(self):
        fim = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        ingest, banco, _, _ = montar(banco=self.banco_com_linha("Parada", fim))
        ingest.persist(evento("Dados3 Maquina", fim + timedelta(minutes=10), EstDir="Parada"))
        a, b = banco.em_ordem()
        self.assertEqual(a["repeats"], 600)  # a linha antiga não foi esticada sobre o silêncio
        self.assertEqual(b["repeats"], 0)

    def test_banco_fora_na_retomada_grava_e_nao_insiste_a_cada_mensagem(self):
        fim = datetime(2026, 11, 20, 17, 0, 0, tzinfo=timezone.utc)
        banco = self.banco_com_linha("Parada", fim)
        banco.falha_leitura = True
        ingest, banco, _, _ = montar(banco=banco)
        for s in range(1, 6):
            ingest.persist(evento("Dados3 Maquina", fim + timedelta(seconds=s), EstDir="Parada"))
        ingest.flush_held(final=True)
        # sem saber a linha antiga, abre UMA linha nova; as seguintes são mantidas nela
        self.assertEqual(len(banco.linhas), 2)
        self.assertEqual(banco.em_ordem()[1]["repeats"], 4)
        self.assertEqual(banco.leituras, 1)



class NovaTentativaNaoDuplica(unittest.TestCase):
    """O POST chegou ao banco e só a resposta se perdeu: a nova tentativa acha a
    linha em vez de gravar a mesma mensagem de novo."""

    def test_timeout_no_post_e_a_linha_ja_existe(self):
        import types
        from unittest import mock

        import requests

        from app.infrastructure import supabase

        class Resp:
            def __init__(self, status, corpo):
                self.status_code, self._corpo, self.text = status, corpo, ""

            def json(self):
                return self._corpo

        class Http:
            def __init__(self):
                self.posts = 0
                self.gets = []

            def post(self, *a, **k):
                self.posts += 1
                raise requests.Timeout("resposta perdida")

            def get(self, url, params=None, timeout=None):
                self.gets.append(params)
                return Resp(200, [{"id": 7}])

        http = Http()
        cfg = types.SimpleNamespace(rest_url="http://banco", http_timeout=1)
        repo = supabase.SupabaseTelemetryRepository(cfg, http)
        with mock.patch.object(supabase.time, "sleep"):
            rid = repo.insert(evento("Dados3 Maquina", datetime(2026, 11, 20, 17, 0, tzinfo=timezone.utc), EstDir="Parada"))
        self.assertEqual(rid, 7)
        self.assertEqual(http.posts, 1)
        self.assertEqual(http.gets[0]["received_at"], "eq.2026-11-20T17:00:00+00:00")

    def test_patch_de_linha_que_nao_existe_mais_nao_conta_como_gravado(self):
        import types

        from app.infrastructure import supabase

        class Resp:
            def __init__(self, corpo):
                self.status_code, self._corpo, self.text = 200, corpo, ""

            def json(self):
                return self._corpo

        class Http:
            corpo = [{"id": 7}]

            def patch(self, url, params=None, json=None, headers=None, timeout=None):
                self.params, self.headers = params, headers
                return Resp(self.corpo)

        http = Http()
        repo = supabase.SupabaseTelemetryRepository(types.SimpleNamespace(rest_url="http://banco", http_timeout=1), http)
        quando = datetime(2026, 11, 20, 17, 0, tzinfo=timezone.utc)
        self.assertIs(repo.extend_hold(7, quando, 3), True)
        self.assertEqual(http.headers["Prefer"], "return=representation")
        http.corpo = []
        self.assertIsNone(repo.extend_hold(7, quando, 3))


if __name__ == "__main__":
    unittest.main()
