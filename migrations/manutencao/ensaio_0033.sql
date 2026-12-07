-- Ensaio da 0033 no banco de produção, numa transação DESFEITA no fim: nada fica.
-- Compara o gráfico (history_series) de antes e de depois nos dados reais, nos
-- campos mais lidos de cada máquina, por minuto e por hora, em duas janelas, e
-- mede o tempo das funções novas. Precisa de /tmp/0033_sem_tx.sql (a 0033 sem
-- begin/commit/notify, feita pelo bloco que chama este arquivo).

\set ON_ERROR_STOP on
\pset pager off
\timing on
begin;
set local statement_timeout = '300s';
set local lock_timeout = '5s';

create temp table casos as
select r.machine_id, r.field, r.category, g.gran, j.since, j.until
  from (select machine_id, field, category,
               row_number() over (partition by machine_id order by sum(n) desc) as k
          from public.telemetry_rollup_hour
         where bucket > now() - interval '3 days'
         group by 1, 2, 3) r
 cross join (values ('minute'), ('hour')) g(gran)
 cross join (values (now() - interval '6 hours', now()),
                    (now() - interval '3 days', now() - interval '2 days')) j(since, until)
 where r.k <= 4;

\echo '== gráfico com as funções de HOJE'
create temp table velho as
select c.machine_id, c.field, c.category, c.gran, c.since, s.bucket, s.min_v, s.max_v,
       round(s.avg_v::numeric, 6) as avg_v, s.n
  from casos c
 cross join lateral public.history_series(c.machine_id, c.field, c.gran, c.category, c.since, c.until) s;

\echo '== aplica a 0033 (desfeita no fim)'
\i /tmp/0033_sem_tx.sql

\echo '== gráfico com as funções NOVAS'
create temp table novo as
select c.machine_id, c.field, c.category, c.gran, c.since, s.bucket, s.min_v, s.max_v,
       round(s.avg_v::numeric, 6) as avg_v, s.n
  from casos c
 cross join lateral public.history_series(c.machine_id, c.field, c.gran, c.category, c.since, c.until) s;

\echo '== RESULTADO: diferentes tem que ser 0'
select (select count(*) from casos) as consultas,
       (select count(*) from velho) as buckets_antes,
       (select count(*) from novo) as buckets_depois,
       (select count(*) from ((table velho except table novo) union all (table novo except table velho)) d)
         as diferentes;

\echo '== estado em vigor agora (função nova), por máquina'
select m.machine_code, count(*) as topicos
  from public.telemetry_state_at(now(), null, null, null) s
  join public.machines m on m.id = s.machine_id
 group by 1 order by 1;

\echo '== resumo por hora (função nova): uma rodada'
select * from public.telemetry_rollup_refresh(5000);

rollback;
\echo '== desfeito: nada mudou no banco'
