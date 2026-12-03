-- 0032: remove o indice duplicado de (machine_id, received_at).
--
-- idx_telemetry_machine_time (machine_id, received_at DESC), da 0001, e
-- telemetry_machine_received_idx (machine_id, received_at), da 0007, atendem
-- exatamente as mesmas consultas: o Postgres le um btree nos dois sentidos. A
-- 0008 ja registrava a redundancia e adiava a consolidacao ate conferir qual
-- dos dois existia em cada ambiente.
--
-- Conferido no RDS de producao em 03/12/2026: os dois existiam;
-- idx_telemetry_machine_time tinha 132 MB e 0 usos (pg_stat_user_indexes),
-- telemetry_machine_received_idx era o usado. Aplicado la nesse dia, junto da
-- 0031, com o banco travando por falta de memoria: 132 MB a menos para caber
-- no cache e uma escrita de indice a menos por leitura gravada.
--
-- Sem transacao (CONCURRENTLY nao roda dentro de uma). Aplicar com:
--   psql "$ADMIN_URI" -v ON_ERROR_STOP=1 -f 0032_drop_indice_duplicado_machine_time.sql
--
-- So remove se o gemeo existir: num ambiente sem a 0007, derrubar este
-- deixaria o Historico sem indice por maquina.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes
    WHERE tablename = 'telemetry' AND indexname = 'telemetry_machine_received_idx'
  ) THEN
    RAISE EXCEPTION 'telemetry_machine_received_idx nao existe: mantenha idx_telemetry_machine_time';
  END IF;
END $$;

DROP INDEX CONCURRENTLY IF EXISTS idx_telemetry_machine_time;

-- ROLLBACK:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_telemetry_machine_time
--       ON telemetry (machine_id, received_at DESC);
