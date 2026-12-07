-- Converte as linhas JÁ gravadas para a regra do Listener (domain/hold.py):
-- mensagem repetida não é linha. Uma máquina, um recorte de tempo por execução
-- (o script de laço chama hora a hora). Não é migration: manutenção, rodada uma
-- vez depois que o Listener novo e a 0033 estiverem no ar.
--
-- O que junta, na mesma categoria da mesma máquina, em ordem de chegada:
--   linhas seguidas com o mesmo valor (payload sem _ts/_raw/DataHora/HoraData) e
--   o mesmo cliente, sem leitura fora de ordem e sem silêncio maior que o normal
--   do tópico (5 x o intervalo típico dele no recorte, no mínimo 30 s; 120 s se
--   não der para medir). Junta também com a última linha ANTES do recorte, para
--   o estado não ser partido na emenda. Silêncio continua sendo fronteira.
-- A primeira linha da sequência fica (id, received_at, payload); held_until vira
-- o fim da última e repeats a soma das mensagens - 1. As outras saem.
-- Nunca toca: payload que não é objeto, linhas a partir de :'corte', e a última
-- linha de cada categoria da máquina (o Listener pode estar estendendo ela).
--
-- Proteção: dentro da transação compara, por categoria, as mensagens (soma de
-- 1 + repeats), o primeiro instante e o último antes e depois. Qualquer
-- diferença = ROLLBACK. seco=true sempre desfaz (ensaio).
--
-- Variáveis (psql -v): maquina (uuid), d0, d1 (o recorte), corte, seco.

\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

CREATE TEMP TABLE alvo ON COMMIT DROP AS
WITH dia AS (
  SELECT id, tenant_id, category, received_at, held_until, repeats, payload
    FROM public.telemetry
   WHERE machine_id = :'maquina'
     AND category IS NOT NULL
     AND received_at >= :'d0'
     AND received_at < least(:'d1'::timestamptz, :'corte'::timestamptz)
),
ancora AS (
  SELECT a.*
    FROM (SELECT DISTINCT category FROM dia) c
   CROSS JOIN LATERAL (
     SELECT t.id, t.tenant_id, t.category, t.received_at, t.held_until, t.repeats, t.payload
       FROM public.telemetry t
      WHERE t.machine_id = :'maquina'
        AND t.category = c.category
        AND t.received_at < :'d0'
      ORDER BY t.received_at DESC, t.id DESC
      LIMIT 1
   ) a
),
ultimas AS (
  SELECT id FROM public.telemetry_latest(ARRAY[:'maquina'::uuid])
)
SELECT x.id, x.category, x.received_at,
       CASE WHEN x.repeats > 0
            THEN greatest(coalesce(x.held_until, x.received_at), x.received_at)
            ELSE x.received_at END AS fim,
       x.repeats,
       CASE WHEN jsonb_typeof(x.payload) = 'object'
             AND (x.payload - '{_ts,_raw,DataHora,HoraData}'::text[]) <> '{}'::jsonb
             AND x.id NOT IN (SELECT id FROM ultimas)
            THEN md5((x.payload - '{_ts,_raw,DataHora,HoraData}'::text[])::text
                     || '|' || coalesce(x.tenant_id::text, '-'))
       END AS sig
  FROM (SELECT * FROM dia UNION ALL SELECT * FROM ancora) x;

-- o ritmo de cada tópico no recorte: o intervalo típico entre mensagens
CREATE TEMP TABLE ritmo ON COMMIT DROP AS
SELECT category,
       greatest(interval '30 seconds',
                5 * percentile_cont(0.5) WITHIN GROUP (ORDER BY passo)) AS limite
  FROM (
    SELECT category,
           CASE WHEN repeats > 0 THEN (fim - received_at) / repeats
                ELSE received_at - lag(fim) OVER (PARTITION BY category ORDER BY received_at, id)
           END AS passo
      FROM alvo
  ) p
 WHERE passo > interval '0'
 GROUP BY category;

CREATE TEMP TABLE grupos ON COMMIT DROP AS
WITH m AS (
  SELECT a.*, lag(sig) OVER w AS psig, lag(fim) OVER w AS pfim
    FROM alvo a
  WINDOW w AS (PARTITION BY category ORDER BY received_at, id)
),
n AS (
  SELECT m.*,
         CASE WHEN sig IS NULL OR psig IS NULL OR sig <> psig
                OR received_at < pfim
                OR received_at - pfim > coalesce(r.limite, interval '120 seconds')
              THEN 1 ELSE 0 END AS novo
    FROM m LEFT JOIN ritmo r USING (category)
)
SELECT id, category, received_at, fim, repeats,
       sum(novo) OVER (PARTITION BY category ORDER BY received_at, id) AS g
  FROM n;

SELECT coalesce(md5(string_agg(f, '|' ORDER BY f)), 'vazio') AS antes,
       (SELECT count(*) FROM grupos) AS linhas_antes
  FROM (
    SELECT category || ':' || sum(1 + repeats) || ':' || min(received_at) || ':' || max(fim) AS f
      FROM grupos GROUP BY category
  ) s \gset

WITH seq AS (
  SELECT category, g,
         (array_agg(id ORDER BY received_at, id))[1] AS primeiro,
         max(fim) AS ate,
         sum(1 + repeats) - 1 AS reps
    FROM grupos
   GROUP BY category, g
  HAVING count(*) > 1
),
atualizadas AS (
  UPDATE public.telemetry t
     SET held_until = s.ate, repeats = s.reps
    FROM seq s
   WHERE t.id = s.primeiro
  RETURNING t.id
),
apagadas AS (
  DELETE FROM public.telemetry t
   USING grupos x
   JOIN seq s ON s.category = x.category AND s.g = x.g
   WHERE t.id = x.id AND x.id <> s.primeiro
  RETURNING t.id
)
SELECT (SELECT count(*) FROM atualizadas) AS estados,
       (SELECT count(*) FROM apagadas) AS removidas \gset

SELECT coalesce(md5(string_agg(f, '|' ORDER BY f)), 'vazio') AS depois
  FROM (
    SELECT t.category || ':' || sum(1 + t.repeats) || ':' || min(t.received_at) || ':' ||
           max(CASE WHEN t.repeats > 0
                    THEN greatest(coalesce(t.held_until, t.received_at), t.received_at)
                    ELSE t.received_at END) AS f
      FROM public.telemetry t
      JOIN alvo a ON a.id = t.id
     GROUP BY t.category
  ) s \gset

SELECT :'antes' = :'depois' AS confere, (:'antes' = :'depois') AND NOT :seco AS gravar \gset
\if :gravar
  COMMIT;
  \echo recorte=:d0 linhas=:linhas_antes estados=:estados removidas=:removidas confere=:confere gravado=sim
\else
  ROLLBACK;
  \echo recorte=:d0 linhas=:linhas_antes estados=:estados removidas=:removidas confere=:confere gravado=nao
\endif
