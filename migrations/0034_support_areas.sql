-- ============================================================================
-- Migration 0034: AREAS de atendimento dos chamados.
--
-- O admin cadastra as areas da Bruno (ex.: Assistencia tecnica, Pecas,
-- Portal). Cada area tem um responsavel da equipe e os e-mails que recebem o
-- aviso de chamado novo. O cliente escolhe a area ao abrir o chamado, e o
-- chamado ja nasce com o responsavel dela (destinado, como no "Destinar a":
-- a situacao continua 'aberto' e o cartao fica na Entrada).
--
--   support_areas             a area: nome, texto que o cliente le,
--                             responsavel e e-mails de recebimento
--   support_tickets.area_id   a area do chamado (+ copia do nome)
--
-- Responsavel vai por id de login (texto, sem FK), como assigned_id: o login
-- vive no provedor de identidade, fora deste banco. A copia do nome evita ler
-- o provedor a cada listagem.
--
-- area_name e copia, com ON DELETE SET NULL no id: o chamado continua dizendo
-- para qual area foi aberto depois que a area sai do cadastro.
--
-- category deixa de ser obrigatoria: com areas cadastradas o cliente escolhe a
-- area, e o "tipo" fixo (maquina, operacao, ...) fica so nos chamados antigos e
-- na abertura sem area. A regra dos valores continua valendo quando preenchida.
--
-- Ordem: esta migration ANTES do backend novo. O backend novo sem ela abre
-- chamados como antes (sem area) e a tela de areas responde 503. O backend
-- anterior com ela nao muda nada (todo chamado que ele abre tem categoria).
-- ============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS support_areas (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name             TEXT        NOT NULL CHECK (char_length(name) BETWEEN 2 AND 60),
    description      TEXT        NOT NULL DEFAULT '' CHECK (char_length(description) <= 160),
    responsible_id   TEXT,
    responsible_name TEXT,
    emails           TEXT[]      NOT NULL DEFAULT '{}'
                     CHECK (cardinality(emails) <= 10),
    active           BOOLEAN     NOT NULL DEFAULT true,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- um nome por area, sem diferenca de maiusculas
CREATE UNIQUE INDEX IF NOT EXISTS uq_support_areas_name
    ON support_areas (lower(name));

ALTER TABLE support_tickets
    ADD COLUMN IF NOT EXISTS area_id   UUID REFERENCES support_areas (id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS area_name TEXT;

ALTER TABLE support_tickets ALTER COLUMN category DROP NOT NULL;

-- Mesmo acesso da tabela operators, copiado como na 0027 e na 0030.
DO $$
DECLARE
    concedido RECORD;
BEGIN
    FOR concedido IN
        SELECT a.grantee::regrole::text AS papel, a.privilege_type AS privilegio
        FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = 'operators'::regclass
          AND a.grantee <> 0
          AND a.grantee <> c.relowner
    LOOP
        EXECUTE format('GRANT %s ON %I TO %s', concedido.privilegio,
                       'support_areas', concedido.papel);
    END LOOP;

    IF (SELECT relrowsecurity FROM pg_class WHERE oid = 'operators'::regclass)
       AND NOT EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = 'operators'::regclass)
    THEN
        ALTER TABLE support_areas ENABLE ROW LEVEL SECURITY;
    END IF;
END $$;

COMMIT;

NOTIFY pgrst, 'reload schema';

-- Conferencia (so leitura):
--   SELECT name, active, responsible_name, cardinality(emails) AS emails
--     FROM support_areas ORDER BY lower(name);
--   SELECT number, area_name, assigned_name, status FROM support_tickets
--    ORDER BY created_at DESC LIMIT 20;
--   SELECT grantee, privilege_type FROM information_schema.role_table_grants
--    WHERE table_name = 'support_areas';
