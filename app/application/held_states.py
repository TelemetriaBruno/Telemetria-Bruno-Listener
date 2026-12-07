"""
Os estados abertos de cada topico de cada maquina (ver domain/hold.py).

A mensagem igual a anterior e ABSORVIDA pelo estado aberto: nao vira linha
nova, so estende "mantido ate" (held_until) e soma uma repeticao. A linha no
banco e atualizada com isso de tempos em tempos (`flush_after`), e uma ultima
vez quando o valor muda, o topico para ou o Listener encerra.

Sem estado aberto na memoria (o Listener acabou de subir, ou o insert anterior
nao devolveu o id), o estado e RETOMADO do banco: a ultima linha do topico, se
tiver o mesmo valor e o topico nao tiver parado desde ela. Assim um reinicio nao
grava a mesma leitura de novo.

Roda na thread de gravacao da esteira (uma so), mas tem trava propria porque o
encerramento e o `execute` direto tambem o chamam.
"""

import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Protocol

from app.application.ports import EventLog, sem_log
from app.domain.entities import TelemetryEvent
from app.domain.hold import HeldState, TopicRhythm, holds_state, state_signature


@dataclass(frozen=True)
class LastState:
    """A ultima linha de um topico no banco."""

    row_id: int
    received_at: datetime
    held_until: datetime | None
    repeats: int
    payload: Any
    tenant_id: str | None = None


class HoldRepository(Protocol):
    def extend_hold(self, row_id: int, held_until: datetime, repeats: int) -> bool:
        """Grava na linha ate quando o valor durou e quantas mensagens iguais
        vieram depois da primeira. True se gravou."""
        ...

    def last_state(self, machine_id: str, category: str) -> LastState | None:
        """A ultima linha do topico (None = o topico nao tem linha). Levanta
        excecao se o banco nao respondeu."""
        ...


# Pior caso de atraso do "mantido ate" no banco. Abaixo dos 15 s em que o painel
# le um topico do motor como parado ao reabrir a tela, e dos 60 s em que o
# consumo medio da frota conta o silencio como motor desligado.
FLUSH_AFTER = timedelta(seconds=10)
# Depois de o banco nao responder a uma retomada, quanto esperar para perguntar
# de novo pelo mesmo topico (a thread de gravacao nao pode ficar presa nele).
RETOMADA_ESPERA_S = 30.0


class HeldStates:
    def __init__(
        self,
        repo: HoldRepository,
        flush_after: timedelta = FLUSH_AFTER,
        log: EventLog = sem_log,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self._repo = repo
        self._flush_after = flush_after
        # log(nivel, evt, **campos); o main.py injeta o de logfmt (limitado: a
        # falha se repete a cada atualizacao de cada estado aberto)
        self._log = log
        self._clock = clock
        self._monotonic = monotonic
        self._abertos: dict[tuple[str, str], HeldState] = {}
        self._ritmo: dict[tuple[str, str], TopicRhythm] = {}
        self._sem_retomada_ate: dict[tuple[str, str], float] = {}
        self._lock = threading.Lock()

    def absorb(self, event: TelemetryEvent) -> bool:
        """True = a mensagem e igual a anterior do topico e foi absorvida pelo
        estado aberto (nao grava linha). False = valor novo (ou o topico tinha
        parado): quem chama grava a linha e depois chama `opened`."""
        if not holds_state(event.category):
            return False
        chave = (event.machine_id, event.category)
        assinatura = state_signature(event.payload)
        with self._lock:
            ritmo = self._ritmo.setdefault(chave, TopicRhythm())
            # o limite vem do ritmo ANTES desta mensagem: um silencio longo nao
            # pode alargar o proprio limite
            limite = ritmo.gap_limit()
            ritmo.arrived(event.received_at)

            st = self._abertos.get(chave)
            if st is None and assinatura is not None:
                st = self._retomar(chave, event, assinatura)
                if st is not None:
                    self._abertos[chave] = st
            if st is not None and st.absorbs(assinatura, event.received_at, limite, event.tenant_id):
                st.repeats += 1
                st.held_until = event.received_at
                if st.written_at is None or event.received_at - st.written_at >= self._flush_after:
                    self._write(st)
                    if st.row_id <= 0:  # a linha foi apagada: esta mensagem abre outra
                        del self._abertos[chave]
                        return False
                return True
            # Mudou (valor, topico parado ou mensagem fora de ordem): o estado
            # anterior termina aqui, com o que ainda nao estava no banco.
            if st is not None:
                if st.dirty:
                    self._write(st)
                del self._abertos[chave]
            return False

    def opened(self, event: TelemetryEvent, row_id: int | None) -> None:
        """A mensagem virou a linha `row_id`: ela abre o estado do topico."""
        if row_id is None or row_id <= 0 or not holds_state(event.category):
            return
        assinatura = state_signature(event.payload)
        if assinatura is None:
            return
        with self._lock:
            self._abertos[(event.machine_id, event.category)] = HeldState(
                row_id=row_id,
                signature=assinatura,
                started_at=event.received_at,
                tenant_id=event.tenant_id,
                written_at=event.received_at,
            )

    def flush_due(self) -> int:
        """Atualiza no banco os estados com repeticoes paradas ha mais de
        `flush_after` (a maquina parou de mandar no meio do estado). Devolve
        quantos atualizou."""
        agora = self._clock()
        feitos = 0
        with self._lock:
            for chave, st in list(self._abertos.items()):
                if st.dirty and st.written_at is not None and agora - st.written_at >= self._flush_after:
                    feitos += self._write(st)
                    if st.row_id <= 0:
                        del self._abertos[chave]
        return feitos

    def flush_all(self) -> int:
        """Grava tudo o que falta (encerramento)."""
        feitos = 0
        with self._lock:
            for chave, st in list(self._abertos.items()):
                if st.dirty:
                    feitos += self._write(st)
                    if st.row_id <= 0:
                        del self._abertos[chave]
        return feitos

    @property
    def open_count(self) -> int:
        return len(self._abertos)

    def _retomar(self, chave: tuple[str, str], event: TelemetryEvent, assinatura: str) -> HeldState | None:
        """A ultima linha do topico no banco, se a mensagem for a continuacao
        dela (mesmo valor e o topico nao parou desde entao)."""
        if self._monotonic() < self._sem_retomada_ate.get(chave, float("-inf")):
            return None
        try:
            ultima = self._repo.last_state(event.machine_id, event.category)
        except Exception as exc:  # banco fora: tenta de novo daqui a pouco
            self._sem_retomada_ate[chave] = self._monotonic() + RETOMADA_ESPERA_S
            self._log("WARN", "estado.retomada_falhou", categoria=event.category, erro=exc)
            return None
        self._sem_retomada_ate.pop(chave, None)
        if ultima is None or ultima.row_id <= 0:
            return None
        if state_signature(ultima.payload) != assinatura:
            return None
        st = HeldState(
            row_id=ultima.row_id,
            signature=assinatura,
            started_at=ultima.received_at,
            tenant_id=ultima.tenant_id,
            held_until=ultima.held_until,
            repeats=ultima.repeats or 0,
            written_repeats=ultima.repeats or 0,
            written_at=ultima.held_until or ultima.received_at,
        )
        # quem decide se continua (valor, cliente, ordem e silencio) e o `absorbs`
        return st

    def _write(self, st: HeldState) -> bool:
        if st.held_until is None:
            return False
        try:
            ok = self._repo.extend_hold(st.row_id, st.held_until, st.repeats)
        except Exception as exc:  # rede, resposta invalida: tenta de novo depois
            self._log("WARN", "estado.falha_atualizar", linha=st.row_id, erro=exc)
            return False
        if ok is None:
            # apagada no banco (ex.: periodo apagado no painel): o estado acaba
            # aqui, e a proxima mensagem igual abre linha nova
            self._log("WARN", "estado.linha_sumiu", linha=st.row_id)
            st.row_id = 0
            return False
        if ok:
            st.written_repeats = st.repeats
            st.written_at = st.held_until
        return bool(ok)
