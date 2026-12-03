-- Compacta leituras repetidas no formato do estado mantido (migration 0026),
-- UMA HORA CHEIA (UTC) por execucao. Nao e migration: e manutencao, rodada a
-- mao com psql, hora a hora, com pausa entre elas.
--
-- Por que existe: de 02/12/2026 13:22 a 03/12/2026 17:46 UTC o Listener rodou
-- com o estado mantido desligado (a checagem tratava 503 como "banco sem 0026",
-- corrigido em de1804d) e gravou toda mensagem da BF6969: ~452 mil linhas, quase
-- todas repeticao da anterior. Elas encheram a memoria do RDS.
--
-- Regra = a do Listener (app/domain/hold.py, app/application/held_states.py):
--   - estado por (machine_id, category); alarme (^alarmes?(\s|$)) nunca e mantido;
--   - "igual" = payload sem _ts, _raw, DataHora, HoraData; payload vazio sem eles
--     nao e comparavel (fica como linha propria);
--   - o estado nao atravessa a hora cheia UTC (por isso uma hora por vez);
--   - leitura que volta no tempo abre estado novo.
-- A primeira linha da sequencia fica (received_at e payload dela), com
-- held_until = chegada da ultima igual e repeats = iguais depois da primeira; as
-- outras saem. Peso no resumo por hora (0023/0026) = 1 + repeats: igual ao de
-- antes, entao o rollup ja calculado continua certo.
--
-- Protecao: dentro da transacao compara, por categoria, o peso (soma de 1 +
-- repeats), o primeiro instante e o ultimo instante (held_until ou received_at)
-- antes e depois. Qualquer diferenca = ROLLBACK.
--
-- Variaveis (psql -v): h_ini, h_fim (a hora cheia) e w_ini, w_fim (a janela do
-- incidente, para nunca tocar linha gravada com o estado mantido ligado).

\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

SELECT coalesce(md5(string_agg(f, '|' ORDER BY f)), 'vazio') AS antes
FROM (
  SELECT machine_id || ':' || category || ':' || sum(1 + repeats) || ':' ||
         min(received_at) || ':' || max(coalesce(held_until, received_at)) AS f
  FROM telemetry
  WHERE received_at >= :'h_ini' AND received_at < :'h_fim'
  GROUP BY machine_id, category
) s \gset

WITH alvo AS (
  SELECT id, machine_id, category, received_at,
         CASE WHEN jsonb_typeof(payload) = 'object'
              THEN nullif(payload - '{_ts,_raw,DataHora,HoraData}'::text[], '{}'::jsonb)
         END AS sig
  FROM telemetry
  WHERE received_at >= :'h_ini' AND received_at < :'h_fim'
    AND received_at >= :'w_ini' AND received_at < :'w_fim'
    AND repeats = 0 AND held_until IS NULL
    AND category !~* '^alarmes?(\s|$)'
),
marcado AS (
  SELECT *,
         CASE WHEN sig IS NULL THEN 1
              WHEN lag(sig) OVER w IS NULL THEN 1
              WHEN sig <> lag(sig) OVER w THEN 1
              WHEN received_at < lag(received_at) OVER w THEN 1
              ELSE 0 END AS novo
  FROM alvo
  WINDOW w AS (PARTITION BY machine_id, category ORDER BY id)
),
grupos AS (
  SELECT id, machine_id, category, received_at,
         sum(novo) OVER (PARTITION BY machine_id, category ORDER BY id) AS g
  FROM marcado
),
sequencias AS (
  SELECT machine_id, category, g, min(id) AS primeiro,
         max(received_at) AS ate, count(*) AS n
  FROM grupos
  GROUP BY machine_id, category, g
  HAVING count(*) > 1
),
atualizadas AS (
  UPDATE telemetry t
     SET held_until = s.ate, repeats = s.n - 1
    FROM sequencias s
   WHERE t.id = s.primeiro
  RETURNING t.id
),
apagadas AS (
  DELETE FROM telemetry t
   USING grupos x
   JOIN sequencias s ON s.machine_id = x.machine_id AND s.category = x.category AND s.g = x.g
   WHERE t.id = x.id AND x.id <> s.primeiro
  RETURNING t.id
)
SELECT (SELECT count(*) FROM atualizadas) AS estados,
       (SELECT count(*) FROM apagadas) AS removidas \gset

SELECT coalesce(md5(string_agg(f, '|' ORDER BY f)), 'vazio') AS depois
FROM (
  SELECT machine_id || ':' || category || ':' || sum(1 + repeats) || ':' ||
         min(received_at) || ':' || max(coalesce(held_until, received_at)) AS f
  FROM telemetry
  WHERE received_at >= :'h_ini' AND received_at < :'h_fim'
  GROUP BY machine_id, category
) s \gset

-- seco=true: ensaio, sempre desfaz (mostra o que faria)
SELECT :'antes' = :'depois' AS confere, (:'antes' = :'depois') AND NOT :seco AS gravar \gset
\if :gravar
  COMMIT;
  \echo hora=:h_ini estados=:estados removidas=:removidas confere=:confere gravado=sim
\else
  ROLLBACK;
  \echo hora=:h_ini estados=:estados removidas=:removidas confere=:confere gravado=nao
\endif
