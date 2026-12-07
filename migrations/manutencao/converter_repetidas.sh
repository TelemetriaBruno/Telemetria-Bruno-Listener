#!/usr/bin/env bash
# Converte as linhas JÁ gravadas para a regra do Listener: mensagem repetida não
# é linha. Roda converter_repetidas.sql hora a hora, máquina por máquina, em
# ordem de tempo (cada hora emenda com o estado que veio da anterior).
#
# Uso, na EC2 (o RDS só aceita conexão de dentro da VPC):
#   bash converter_repetidas.sh <corte> [seco|gravar] [codigo_maquina ...]
#     corte   instante UTC em que o Listener novo entrou no ar, ex. 2026-12-07T13:00:00Z.
#             Nada a partir dele é tocado.
#     seco    (padrão) roda tudo e desfaz cada hora: mostra o que faria.
#     gravar  grava cada hora que confere (mensagens, primeiro e último instante
#             iguais antes e depois, por categoria); a que não confere é desfeita.
#     DESDE / ATE (variáveis de ambiente, opcionais, UTC): só as horas nesse
#             intervalo, para ensaiar um pedaço.
#     código: parte do machine_code basta (BF6969 acha "TRHD BF6969"); sem
#             código, todas as máquinas.
#
# Para no primeiro erro de banco (a hora em curso é desfeita pelo próprio psql).
# Pode ser rodado de novo: o que já foi convertido não muda.
set -euo pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
CORTE=${1:?informe o corte, ex. 2026-12-07T13:00:00Z}
MODO=${2:-seco}
shift $(( $# < 2 ? $# : 2 ))
case $MODO in
  seco) SECO=true ;;
  gravar) SECO=false ;;
  *) echo "modo: seco ou gravar" >&2; exit 2 ;;
esac

ADMIN_URI=$(sudo grep -ohE "postgres(ql)?://telemetria_admin:[^\"' ]+" /root/migracao.env | head -1)
[ -n "$ADMIN_URI" ] || { echo "ADMIN_URI não encontrada" >&2; exit 1; }
export PGTZ=UTC
q() { psql "$ADMIN_URI" -XAtq -v ON_ERROR_STOP=1 "$@" </dev/null; }

[[ $CORTE =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] \
  || { echo "corte em UTC, no formato 2026-12-07T13:00:00Z" >&2; exit 2; }
# o corte não pode estar no futuro: o que o Listener antigo ainda gravasse depois
# dele ficaria de fora
for v in "${DESDE:-}" "${ATE:-}"; do
  [[ -z $v || $v =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] \
    || { echo "DESDE/ATE em UTC, no formato 2026-12-07T13:00:00Z" >&2; exit 2; }
done
[ "$(q -c "select '$CORTE'::timestamptz <= now()")" = t ] \
  || { echo "corte no futuro: $CORTE" >&2; exit 2; }

LOG=~/converter-repetidas-$(date -u +%Y%m%dT%H%M%SZ)-$MODO.log
echo "modo=$MODO corte=$CORTE log=$LOG"

maquinas=$(q -c "select id || ' ' || regexp_replace(machine_code, '\s+', ' ', 'g')
                    from public.machines order by machine_code")
total_rem=0; total_falhas=0

while read -r ID CODIGO; do
  [ -n "$ID" ] || continue
  if [ $# -gt 0 ]; then
    achou=0; for c in "$@"; do [[ $CODIGO == *"$c"* ]] && achou=1; done
    [ $achou = 1 ] || continue
  fi
  conta="select count(*) || ' linhas, ' || coalesce(sum(1 + repeats), 0) || ' mensagens'
           from public.telemetry where machine_id = '$ID' and received_at < '$CORTE'"
  echo "== $CODIGO: antes $(q -c "$conta")"
  horas=$(q -c "select to_char(h, 'YYYY-MM-DD\"T\"HH24:00:00\"Z\"') || '/' ||
                       to_char(h + interval '1 hour', 'YYYY-MM-DD\"T\"HH24:00:00\"Z\"')
                  from (select distinct date_trunc('hour', received_at) h
                          from public.telemetry
                         where machine_id = '$ID' and received_at < '$CORTE'
                           and received_at >= coalesce(nullif('${DESDE:-}', '')::timestamptz, '-infinity')
                           and received_at <  coalesce(nullif('${ATE:-}', '')::timestamptz, 'infinity')) s
                 order by h")
  rem=0; falhas=0; n=0
  for HH in $horas; do
    H=${HH%/*}; H1=${HH#*/}
    saida=$(q -v maquina="$ID" -v d0="$H" -v d1="$H1" -v corte="$CORTE" -v seco="$SECO" \
              -f "$DIR/converter_repetidas.sql") \
      || { echo "ERRO no recorte $H de $CODIGO; parei aqui (a hora foi desfeita)" | tee -a "$LOG" >&2; exit 1; }
    echo "$CODIGO $saida" >> "$LOG"
    r=$(sed -n 's/.*removidas=\([0-9]*\).*/\1/p' <<<"$saida"); rem=$(( rem + ${r:-0} ))
    if grep -q 'confere=f' <<<"$saida"; then falhas=$(( falhas + 1 )); echo "  NÃO CONFERE, desfeita: $H"; fi
    n=$(( n + 1 ))
    if (( n % 24 == 0 )); then echo "  ... $H: $n horas, $rem linhas a menos até aqui"; fi
  done
  echo "   $CODIGO: $n horas, $rem linhas a menos, $falhas horas que não conferiram"
  if [ "$MODO" = gravar ]; then echo "   depois $(q -c "$conta")"; fi
  total_rem=$(( total_rem + rem )); total_falhas=$(( total_falhas + falhas ))
done <<<"$maquinas"

echo "TOTAL: $total_rem linhas a menos, $total_falhas horas que não conferiram (modo $MODO)"
