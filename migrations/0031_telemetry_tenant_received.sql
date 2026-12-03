-- ============================================================================
-- Migration 0031: índice (tenant_id, received_at DESC) em telemetry.
--
-- A carga inicial do painel de um CLIENTE pede as leituras mais recentes da
-- empresa dele: WHERE tenant_id = $1 ORDER BY received_at DESC LIMIT n. Sem
-- este índice, o Postgres percorre o índice de received_at da tabela inteira
-- e descarta as linhas das outras empresas. Para um cliente com poucas linhas
-- (a SHR tinha 3% da tabela em 03/12/2026) isso lia GBs do disco, passava do
-- teto de 15 s do backend e o painel recebia 502.
--
-- CONCURRENTLY: não trava as gravações do Listener enquanto o índice é
-- criado, mas NÃO roda dentro de transação (sem BEGIN/COMMIT aqui) e leva
-- alguns minutos na tabela grande.
--
-- Se a criação cair no meio, sobra um índice INVALID com este nome, e o IF NOT
-- EXISTS passaria por cima dele. Conferir e, se for o caso, refazer:
--   SELECT indexrelid::regclass, indisvalid FROM pg_index
--    WHERE indrelid = 'telemetry'::regclass AND NOT indisvalid;
--   DROP INDEX CONCURRENTLY idx_telemetry_tenant_received;
-- ============================================================================

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_telemetry_tenant_received
    ON telemetry (tenant_id, received_at DESC);

-- Conferência (só leitura): o plano da carga inicial deve usar o índice novo.
--   EXPLAIN SELECT * FROM telemetry WHERE tenant_id = '<id>'
--    ORDER BY received_at DESC LIMIT 500;
