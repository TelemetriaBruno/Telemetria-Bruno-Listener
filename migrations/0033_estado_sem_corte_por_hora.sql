-- Estado sem corte por hora: a linha da telemetria pode durar dias.
--
-- REGRA DO USUÁRIO (pedida em várias conversas, cobrada de novo em 06/12/2026)
-- Mensagem repetida NUNCA vira linha. O banco guarda o valor e o período em que
-- ele valeu. Até aqui o Listener abria linha nova a cada hora cheia, mesmo com o
-- valor igual (uma linha repetida por tópico por hora), porque as funções abaixo
-- só sabiam ler estados de no máximo uma hora:
--   - history_series voltava só 1 h antes da janela para achar o estado aberto;
--   - o resumo por hora somava cada linha inteira na hora em que ela começou.
-- O Listener novo (domain/hold.py) só fecha a linha quando o valor muda ou o
-- tópico para de chegar. Esta migration ensina o banco a ler isso.
--
-- O QUE MUDA (nenhuma tabela; só funções)
--   telemetry_state_at   (nova) o estado que já valia num instante, por máquina e
--                        categoria: a última linha antes dele, se ainda valia.
--   telemetry_leituras_no_trecho  (nova) quantas leituras de um estado caem num
--                        trecho de tempo, sem gerá-las.
--   history_series       lê o estado aberto no começo da janela, de qualquer
--                        idade, e conta as 1 + repeats leituras do estado em cada
--                        bucket em vez de gerar uma linha por leitura repetida.
--                        Mesmo resultado de antes.
--   telemetry_rollup_refresh  resume por HORA fechada, com os estados que tocam a
--                        hora (inclusive os que começaram dias antes), em vez de
--                        somar cada linha uma vez pelo id. Refaz a hora inteira
--                        (apaga e grava), então rodar de novo não duplica.
--
-- Ordem de publicação: ESTA migration, depois o backend (que passa a usar
-- telemetry_state_at), depois o Listener. As funções novas leem igual as linhas
-- antigas (cortadas na hora), então podem ir antes do Listener.
--
-- Roda em transação, sem passos: só funções, nenhuma linha é tocada.

begin;

-- O estado que valia em p_at: para cada (máquina, categoria) no escopo, a última
-- linha com received_at < p_at, se coalesce(held_until, received_at) >= p_at.
-- Salta de categoria em categoria pelo índice (machine_id, category, received_at),
-- como telemetry_latest (0022): duas buscas no índice por tópico.
create or replace function public.telemetry_state_at(
    p_at          timestamptz,
    p_machine_id  uuid default null,
    p_tenant_id   uuid default null,
    p_category    text default null
)
returns setof public.telemetry
language sql
stable
parallel safe
as $$
    with recursive maquinas as (
        select m.id
          from public.machines m
         where (p_machine_id is null or m.id = p_machine_id)
           and (p_tenant_id is null or m.tenant_id = p_tenant_id)
    ),
    categorias(machine_id, category) as (
        select mq.id,
               coalesce(p_category, (
                   select t.category
                     from public.telemetry t
                    where t.machine_id = mq.id and t.category is not null
                    order by t.category
                    limit 1
               ))
          from maquinas mq
        union all
        select c.machine_id, (
                   select t.category
                     from public.telemetry t
                    where t.machine_id = c.machine_id and t.category > c.category
                    order by t.category
                    limit 1
               )
          from categorias c
         where c.category is not null
           and p_category is null
    )
    select l.*
      from categorias c
     cross join lateral (
        select t.*
          from public.telemetry t
         where t.machine_id = c.machine_id
           and t.category = c.category
           and t.received_at < p_at
           and (p_tenant_id is null or t.tenant_id = p_tenant_id)
         order by t.received_at desc
         limit 1
     ) l
     where c.category is not null
       and p_at is not null
       and coalesce(l.held_until, l.received_at) >= p_at;
$$;

grant execute on function public.telemetry_state_at(timestamptz, uuid, uuid, text) to public;


-- Quantas das 1 + p_r leituras de um estado caem em [p_lo, p_hi] (p_hi incluído
-- se p_hi_incluso, senão excluído). As leituras ficam em
-- p_ts + (p_te - p_ts) * i / p_r, i = 0..p_r: é a mesma recomposição de 0026,
-- contada em vez de gerada.
create or replace function public.telemetry_leituras_no_trecho(
    p_ts timestamptz, p_te timestamptz, p_r integer,
    p_lo timestamptz, p_hi timestamptz, p_hi_incluso boolean
)
returns bigint
language sql
immutable
parallel safe
as $$
    select case
        when p_hi < p_lo or (p_hi = p_lo and not p_hi_incluso) then 0
        -- leitura única, ou todas no mesmo instante
        when coalesce(p_r, 0) = 0 or p_te <= p_ts then
            case when p_ts >= p_lo and (p_ts < p_hi or (p_hi_incluso and p_ts = p_hi))
                 then 1 + coalesce(p_r, 0) else 0 end
        else greatest(0,
                 least(p_r::numeric,
                       case when p_hi_incluso
                            then floor(extract(epoch from (p_hi - p_ts)) * p_r / extract(epoch from (p_te - p_ts)) + 1e-9)
                            else ceil(extract(epoch from (p_hi - p_ts)) * p_r / extract(epoch from (p_te - p_ts)) - 1e-9) - 1
                       end)
               - greatest(0::numeric,
                       ceil(extract(epoch from (p_lo - p_ts)) * p_r / extract(epoch from (p_te - p_ts)) - 1e-9))
               + 1)::bigint
    end
$$;

grant execute on function public.telemetry_leituras_no_trecho(timestamptz, timestamptz, integer, timestamptz, timestamptz, boolean) to public;


-- history_series (o trecho que o rollup não cobre: hora corrente, minuto,
-- segundo). Um estado vale 1 + repeats leituras do mesmo valor, espaçadas por
-- igual de received_at a held_until (como em 0026). Antes elas eram geradas uma a
-- uma e agrupadas, o que com um estado de dias geraria milhões de linhas; agora,
-- para cada bucket que o estado toca, CONTA quantas delas caem nele (aritmética
-- sobre o índice i da leituras: instante_i = received_at + passo * i). Mesmo
-- resultado que gerá-las.
create or replace function public.history_series(
    p_machine_id   uuid,
    p_field        text,
    p_granularity  text    default 'hour',
    p_category     text    default null,
    p_since        timestamptz default null,
    p_until        timestamptz default null
)
returns table (
    bucket   timestamptz,
    min_v    double precision,
    max_v    double precision,
    avg_v    double precision,
    n        bigint
)
language sql
stable
parallel safe
as $$
    with base as (
        -- estados que começam na janela
        select t.received_at as ts, t.held_until as te, t.repeats as r, t.payload -> p_field as jv
          from public.telemetry t
         where p_category is not null
           and t.machine_id = p_machine_id
           and t.category = p_category
           and t.received_at >= coalesce(p_since, '-infinity'::timestamptz)
           and t.received_at <= coalesce(p_until, 'infinity'::timestamptz)
        union all
        select t.received_at, t.held_until, t.repeats, t.payload -> p_field
          from public.telemetry t
         where p_category is null
           and t.machine_id = p_machine_id
           and t.category is not null
           and t.received_at >= coalesce(p_since, '-infinity'::timestamptz)
           and t.received_at <= coalesce(p_until, 'infinity'::timestamptz)
        union all
        -- o estado que já valia no começo da janela, de qualquer idade
        select s.received_at, s.held_until, s.repeats, s.payload -> p_field
          from public.telemetry_state_at(p_since, p_machine_id, null, p_category) s
         where p_since is not null
    ),
    numeric_only as (
        select ts,
               -- leitura única (repeats = 0) é um ponto só, em received_at
               case when r > 0 then greatest(coalesce(te, ts), ts) else ts end as te,
               r,
               (jv #>> '{}')::double precision as v
          from base
         where jv is not null
           and (
                 jsonb_typeof(jv) = 'number'
              or (
                     jsonb_typeof(jv) = 'string'
                 and (jv #>> '{}') ~ '^[-+]?[0-9]*\.?[0-9]+([eE][-+]?[0-9]+)?$'
                 )
           )
    ),
    recorte as (
        select ts, te, r, v,
               greatest(ts, coalesce(p_since, '-infinity'::timestamptz)) as a,
               least(te, coalesce(p_until, 'infinity'::timestamptz))     as b
          from numeric_only
    ),
    pedacos as (
        select rc.ts, rc.te, rc.r, rc.v, rc.a, rc.b,
               bk.b0 at time zone interval '-03:00' as ini,
               (bk.b0 + ('1 ' || p_granularity)::interval) at time zone interval '-03:00' as fim
          from recorte rc
         cross join lateral generate_series(
                 date_trunc(p_granularity, rc.a at time zone interval '-03:00'),
                 rc.b at time zone interval '-03:00',
                 ('1 ' || p_granularity)::interval
               ) as bk(b0)
         where rc.b >= rc.a
    ),
    pesos as (
        select ini as bucket, v,
               public.telemetry_leituras_no_trecho(ts, te, r, greatest(a, ini), least(b, fim), b < fim) as w
          from pedacos
    )
    select bucket,
           min(v)  as min_v,
           max(v)  as max_v,
           sum(v * w) / sum(w) as avg_v,
           sum(w)::bigint as n
      from pesos
     where w > 0
     group by bucket
     order by bucket;
$$;

grant execute on function public.history_series(uuid, text, text, text, timestamptz, timestamptz) to public;


-- Rollup por HORA fechada (5 min de margem, como em 0026). Cada chamada avança
-- até 24 horas a partir de covered_until (e refaz as 3 anteriores) e refaz cada
-- hora inteira com os estados
-- que a tocam: os que começam nela e o que já valia no começo dela (de qualquer
-- idade). O peso de um estado numa hora é quantas das suas 1 + repeats leituras
-- (espaçadas por igual, como em history_series) caem nela. Mesmo contrato de retorno de antes
-- (o backend lê ultimo_id, em_dia e coberto_ate).
create or replace function public.telemetry_rollup_refresh(p_batch integer default 5000)
returns table (ultimo_id bigint, em_dia boolean, coberto_ate timestamptz)
language plpgsql
security definer
set search_path = public, pg_temp
set timezone = 'UTC'
as $$
declare
    v_cutoff timestamptz := date_trunc('hour', now() - interval '5 minutes');
    v_from   timestamptz;
    v_to     timestamptz;
    v_ini    timestamptz;
begin
    -- um por vez; se outro processo já está somando, este sai sem fazer nada
    select s.covered_until into v_from
      from telemetry_rollup_state s
     where s.singleton
       for update skip locked;
    if not found then
        return;
    end if;

    if v_from is null then
        select date_trunc('hour', min(t.received_at)) into v_from from telemetry t;
        v_from := coalesce(v_from, v_cutoff);
    end if;
    v_to := least(v_from + interval '24 hours', v_cutoff);
    -- refaz também as 3 horas anteriores: linha gravada com atraso (fila do
    -- Listener depois de lentidão no banco) ou "mantido até" atualizado depois
    -- ainda entram. Era o que o recorte por id garantia em 0023.
    v_ini := v_from - interval '3 hours';

    if v_to > v_from then
        delete from telemetry_rollup_hour r where r.bucket >= v_ini and r.bucket < v_to;

        insert into telemetry_rollup_hour as r
               (machine_id, field, category, bucket, min_v, max_v, sum_v, n)
        with estados as (
            select t.machine_id, t.category, t.received_at as ts,
                   case when t.repeats > 0
                        then greatest(coalesce(t.held_until, t.received_at), t.received_at)
                        else t.received_at end as te,
                   t.repeats as rep, t.payload
              from telemetry t
             where t.received_at >= v_ini and t.received_at < v_to
               and t.category is not null
            union all
            select s.machine_id, s.category, s.received_at,
                   case when s.repeats > 0
                        then greatest(coalesce(s.held_until, s.received_at), s.received_at)
                        else s.received_at end,
                   s.repeats, s.payload
              from telemetry_state_at(v_ini) s
        ),
        por_hora as (
            select e.machine_id, e.category, e.payload, h.h0 as hora,
                   telemetry_leituras_no_trecho(
                       e.ts, e.te, e.rep,
                       greatest(e.ts, h.h0),
                       least(e.te, h.h0 + interval '1 hour'),
                       e.te < h.h0 + interval '1 hour'
                   ) as w
              from estados e
             cross join lateral generate_series(
                     date_trunc('hour', greatest(e.ts, v_ini)),
                     least(e.te, v_to - interval '1 microsecond'),
                     interval '1 hour'
                   ) as h(h0)
        ),
        campos as (
            select p.machine_id, kv.key as field, p.category, p.hora, x.v, p.w
              from por_hora p
             cross join lateral jsonb_each(
                     case when jsonb_typeof(p.payload) = 'object' then p.payload else '{}'::jsonb end
                   ) as kv(key, value)
             cross join lateral (select telemetry_numeric(kv.value) as v) as x
             where kv.key not in ('_ts', '_raw', 'raw_hex', 'DataHora', 'HoraData')
               and x.v is not null
               and p.w > 0
        ),
        agregado as (
            select machine_id, field, category, hora,
                   min(v) as mn, max(v) as mx, sum(v * w) as sv, sum(w)::bigint as nn
              from campos
             group by machine_id, field, category, hora
        )
        select machine_id, field, category, hora, mn, mx, sv, nn
          from agregado;
    end if;

    update telemetry_rollup_state s
       set covered_until = greatest(v_to, v_from),
           last_id = coalesce((select max(t.id) from telemetry t), 0),
           updated_at = now()
     where s.singleton;

    return query
        select s.last_id, s.covered_until >= v_cutoff, s.covered_until
          from telemetry_rollup_state s
         where s.singleton;
end
$$;

grant execute on function public.telemetry_rollup_refresh(integer) to public;

-- O PostgREST guarda as funções em cache: sem isto a rota nova responde PGRST202
-- até ele reiniciar.
notify pgrst, 'reload schema';

commit;

-- CONFERIR
--   select count(*) from telemetry_state_at(now());   -- um estado por tópico vivo
--   select * from telemetry_rollup_state;              -- covered_until perto de agora
--
-- ROLLBACK
--   drop function if exists public.telemetry_state_at(timestamptz, uuid, uuid, text);
--   e recriar history_series e telemetry_rollup_refresh de 0026 (rodar só esses
--   dois blocos de 0026). Só volte isto com o Listener antigo no ar: o novo grava
--   estados de várias horas, que as funções de 0026 não leem.
