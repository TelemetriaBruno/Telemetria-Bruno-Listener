"""
Regra de gravacao do Listener: mensagem repetida NUNCA vira linha no banco.

Regra do usuario (pedida em varias conversas, a ultima em 06/12/2026): quando o
valor que chega num topico e igual ao anterior, o painel o mostra ao vivo e o
banco NAO grava de novo. O banco guarda o valor e o periodo em que ele valeu.
Exemplo dele: as 14h a bateria marcava 24 V e as 15h caiu para 12 V; o historico
diz que ela ficou uma hora em 24 V e depois caiu.

Cada linha da telemetria e um ESTADO:
  - received_at: quando o valor chegou pela primeira vez;
  - held_until:  a chegada da ultima mensagem igual (NULL = mensagem unica);
  - repeats:     quantas mensagens iguais vieram depois da primeira.

O estado so termina quando:
  - o valor muda; ou
  - o topico parou de chegar: o intervalo desde a ultima mensagem passou do que
    e normal PARA AQUELE TOPICO, medido nas ultimas mensagens dele (ver
    `gap_limit`). Silencio e informacao (a maquina nao estava mandando); a
    mensagem repetida nao e.
Nao ha corte por hora, nem por reinicio do Listener (ele retoma a ultima linha
do banco), nem modo que grave toda mensagem.

"Igual" ignora so o que muda sozinho a cada mensagem: a hora do aparelho
(DataHora/HoraData, e o _ts derivado dela) e o texto bruto (_raw, que a contem).
"""

import json
import statistics
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta

# chaves que mudam a cada mensagem sem que o VALOR mude
_VOLATEIS = frozenset({"_ts", "_raw", "DataHora", "HoraData"})

# O topico "parou" quando o intervalo passa de GAP_FATOR vezes o intervalo
# tipico dele (mediana dos ultimos), e nunca com menos de GAP_MINIMO: um topico
# rapido (~1 s) que fica 30 s calado parou; um de rodizio (~15-26 s) pode
# atrasar ate ~2 min sem que isso seja silencio.
GAP_FATOR = 5
GAP_MINIMO = timedelta(seconds=30)
# Antes de conhecer o ritmo do topico (logo depois de o Listener subir).
GAP_INICIAL = timedelta(seconds=120)
INTERVALOS_GUARDADOS = 8
INTERVALOS_MINIMOS = 3


def state_signature(payload: dict | None) -> str | None:
    """O valor da mensagem, para comparar com a anterior. None = nao
    comparavel (payload que nao e objeto, ou so com a hora)."""
    if not isinstance(payload, dict):
        return None
    corpo = {k: v for k, v in payload.items() if k not in _VOLATEIS}
    if not corpo:
        return None
    return json.dumps(corpo, sort_keys=True, ensure_ascii=False, default=str)


def holds_state(category: str | None) -> bool:
    """Todo topico com categoria segue a regra, alarme inclusive: o alarme
    repetido e a maquina repetindo a mesma mensagem, nao um disparo novo."""
    return bool(category)


@dataclass
class TopicRhythm:
    """O ritmo de um topico: os ultimos intervalos entre mensagens dele."""

    last_arrival: datetime | None = None
    intervals: deque = field(default_factory=lambda: deque(maxlen=INTERVALOS_GUARDADOS))

    def gap_limit(self) -> timedelta:
        """Quanto tempo sem mensagem ainda e o ritmo normal do topico."""
        if len(self.intervals) < INTERVALOS_MINIMOS:
            return GAP_INICIAL
        tipico = statistics.median(i.total_seconds() for i in self.intervals)
        return max(GAP_MINIMO, timedelta(seconds=tipico * GAP_FATOR))

    def arrived(self, instant: datetime) -> None:
        if self.last_arrival is not None and instant > self.last_arrival:
            self.intervals.append(instant - self.last_arrival)
        if self.last_arrival is None or instant > self.last_arrival:
            self.last_arrival = instant


@dataclass
class HeldState:
    """O estado aberto de um topico de uma maquina: a linha que o representa no
    banco e o quanto dele ainda nao foi escrito la."""

    row_id: int
    signature: str
    started_at: datetime
    # o cliente da linha: maquina que muda de cliente abre linha nova, senao o
    # cliente novo nao veria o estado gravado com o antigo
    tenant_id: str | None = None
    held_until: datetime | None = None
    repeats: int = 0
    # o que o banco ja sabe: as repeticoes ate a ultima atualizacao da linha
    written_repeats: int = 0
    written_at: datetime | None = None

    @property
    def dirty(self) -> bool:
        return self.repeats != self.written_repeats

    @property
    def last_seen(self) -> datetime:
        return self.held_until or self.started_at

    def absorbs(
        self, signature: str | None, received_at: datetime, gap_limit: timedelta, tenant_id: str | None = None
    ) -> bool:
        """A mensagem e a continuacao deste estado: mesmo valor, mesmo cliente,
        sem voltar no tempo e sem silencio maior que o normal do topico."""
        return (
            signature is not None
            and signature == self.signature
            and tenant_id == self.tenant_id
            and received_at >= self.last_seen
            and received_at - self.last_seen <= gap_limit
        )
