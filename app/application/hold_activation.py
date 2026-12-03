"""
Liga o estado mantido quando o banco confirma que pode (migration 0026).

A checagem roda em segundo plano, sem segurar a conexao ao broker: o Listener
comeca a receber na hora e, enquanto o banco nao responde, grava toda leitura
(o modo de antes do estado mantido, nada se perde). Resposta indefinida (rede,
5xx: PostgREST subindo, RDS fora) e tentada de novo, para sempre, com espera
crescente; so uma resposta definitiva do banco ("nao tem as colunas", "sem
permissao") desliga o estado mantido.

Por que: em 02/12/2026 o RDS voltou depois dos servicos e em 03/12 o restart
diario do apt subiu o PostgREST junto com o Listener. A checagem antiga, feita
uma vez so, leu o 503 como "banco sem 0026" e o estado mantido ficou desligado
ate o restart seguinte: cada mensagem virou uma linha e o banco travou.
"""

from __future__ import annotations

import time
from typing import Callable

from app.application.ports import EventLog, sem_log

# Espera entre tentativas, em segundos; a ultima se repete.
ESPERAS_S = (2.0, 5.0, 10.0, 30.0)
# Com o banco fora por horas, um aviso a cada tantas tentativas basta.
AVISAR_A_CADA = 20


def activate_hold_when_ready(
    check: Callable[[], bool | None],
    enable: Callable[[], None],
    log: EventLog = sem_log,
    sleep: Callable[[float], None] = time.sleep,
    waits: tuple[float, ...] = ESPERAS_S,
    should_stop: Callable[[], bool] = lambda: False,
) -> bool | None:
    """Repete `check` ate uma resposta definitiva. True chama `enable` e
    devolve True; False devolve False; `should_stop` encerra com None."""
    tentativa = 0
    while not should_stop():
        tentativa += 1
        resultado = check()
        if resultado is True:
            enable()
            log("INFO", "estado.ligado", tentativas=tentativa)
            return True
        if resultado is False:
            # o motivo exato veio na linha estado.* anterior
            log("WARN", "estado.desligado", motivo="banco_sem_0026")
            return False
        espera = waits[min(tentativa - 1, len(waits) - 1)]
        if tentativa == 1 or tentativa % AVISAR_A_CADA == 0:
            log("WARN", "estado.verificacao_adiada", tentativas=tentativa, proxima_em_s=espera)
        sleep(espera)
    return None
