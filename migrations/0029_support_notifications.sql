-- ============================================================================
-- Migration 0029: AVISOS dos chamados (sino do painel).
--
-- Cada acao num chamado grava um evento; o sino de cada pessoa mostra os do
-- OUTRO lado no alcance dela:
--   equipe   chamado novo e resposta do cliente, e o chamado destinado a ela;
--   cliente  toda acao da equipe nos chamados da empresa dele (resposta,
--            situacao, responsavel, urgencia, movimentacao no quadro).
-- Ninguem e avisado da propria acao.
--
--   support_ticket_events        o que aconteceu, com copias do que o aviso
--                                mostra (numero, assunto, cliente): o sino le
--                                uma tabela so
--   support_notification_state   por pessoa: ate onde viu (contador) e ate
--                                onde limpou (lista). Fica no banco, e nao no
--                                navegador, para o celular e o computador
--                                concordarem.
--
-- tenant_id sem FK: e copia, como tenant_name. O evento e lido pelo alcance do
-- cliente; um cliente apagado nao tem mais quem leia.
--
-- Ordem: esta migration ANTES do backend novo, junto com a 0028. O backend
-- novo sem ela funciona, so sem avisos (o sino fica vazio e o log registra
-- chamado.aviso_falhou). O backend anterior com ela nao muda nada.
-- ============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS support_ticket_events (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    ticket_id            UUID        NOT NULL REFERENCES support_tickets (id) ON DELETE CASCADE,
    ticket_number        BIGINT      NOT NULL,
    subject              TEXT        NOT NULL,
    tenant_id            UUID,
    tenant_name          TEXT,
    ticket_created_by_id TEXT        NOT NULL,
    kind                 TEXT        NOT NULL CHECK (kind IN ('aberto', 'mensagem', 'andamento')),
    actor_id             TEXT        NOT NULL,
    actor_name           TEXT        NOT NULL,
    actor_side           TEXT        NOT NULL CHECK (actor_side IN ('cliente', 'equipe')),
    status               TEXT,
    priority             TEXT,
    assigned_changed     BOOLEAN     NOT NULL DEFAULT false,
    assigned_name        TEXT,
    target_id            TEXT,
    stage_changed        BOOLEAN     NOT NULL DEFAULT false,
    excerpt              TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- sino da equipe (todos os clientes) e do cliente (a empresa dele), os dois
-- do mais novo para o mais velho
CREATE INDEX IF NOT EXISTS idx_support_ticket_events_created
    ON support_ticket_events (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_support_ticket_events_tenant
    ON support_ticket_events (tenant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS support_notification_state (
    user_id     TEXT        PRIMARY KEY,
    seen_at     TIMESTAMPTZ,
    cleared_at  TIMESTAMPTZ,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Mesmo acesso da tabela operators, copiado como na 0027.
DO $$
DECLARE
    concedido RECORD;
    tabela    TEXT;
BEGIN
    FOR concedido IN
        SELECT a.grantee::regrole::text AS papel, a.privilege_type AS privilegio
        FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = 'operators'::regclass
          AND a.grantee <> 0
          AND a.grantee <> c.relowner
    LOOP
        FOREACH tabela IN ARRAY ARRAY['support_ticket_events', 'support_notification_state'] LOOP
            EXECUTE format('GRANT %s ON %I TO %s', concedido.privilegio, tabela, concedido.papel);
        END LOOP;
    END LOOP;

    IF (SELECT relrowsecurity FROM pg_class WHERE oid = 'operators'::regclass)
       AND NOT EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = 'operators'::regclass)
    THEN
        ALTER TABLE support_ticket_events ENABLE ROW LEVEL SECURITY;
        ALTER TABLE support_notification_state ENABLE ROW LEVEL SECURITY;
    END IF;
END $$;

COMMIT;

NOTIFY pgrst, 'reload schema';

-- Conferencia (so leitura):
--   SELECT created_at, ticket_number, kind, actor_side, actor_name, status
--     FROM support_ticket_events ORDER BY created_at DESC LIMIT 20;
--   SELECT grantee, table_name, privilege_type
--     FROM information_schema.role_table_grants
--    WHERE table_name IN ('support_ticket_events', 'support_notification_state');
