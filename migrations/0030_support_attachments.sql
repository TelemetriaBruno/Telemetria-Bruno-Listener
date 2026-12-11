-- ============================================================================
-- Migration 0030: ANEXOS dos chamados (imagens e arquivos).
--
-- O cliente (e a equipe) anexa arquivos na abertura do chamado ou numa
-- resposta. O arquivo em si fica fora do banco, no armazenamento do backend
-- (S3 privado, pasta chamados/<id>); aqui fica o registro dele.
--
-- O arquivo sobe antes da mensagem, sozinho: a linha nasce com ticket_id e
-- message_id nulos ("solto", so de quem enviou) e e presa ao chamado quando a
-- abertura ou a resposta o cita. message_id nulo num anexo preso ao chamado:
-- e da abertura (a descricao fica no proprio chamado, nao e mensagem).
--
-- Tambem: uma resposta pode ser SO anexo (o cliente manda a foto e mais
-- nada). A regra do texto em support_ticket_messages passa de 1..4000 para
-- 0..4000 caracteres; o backend continua exigindo texto quando nao ha anexo.
--
-- Ordem: esta migration ANTES do backend novo. O backend novo sem ela abre e
-- le os chamados normalmente (sem anexos), mas o envio de arquivo falha. O
-- backend anterior com ela nao muda nada.
-- ============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS support_ticket_attachments (
    id              UUID        PRIMARY KEY,
    ticket_id       UUID        REFERENCES support_tickets (id) ON DELETE CASCADE,
    message_id      UUID        REFERENCES support_ticket_messages (id) ON DELETE CASCADE,
    uploaded_by_id  TEXT        NOT NULL,
    file_name       TEXT        NOT NULL CHECK (char_length(file_name) BETWEEN 1 AND 120),
    content_type    TEXT        NOT NULL,
    size_bytes      BIGINT      NOT NULL CHECK (size_bytes > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- conversa de um chamado, na ordem
CREATE INDEX IF NOT EXISTS idx_support_ticket_attachments_ticket
    ON support_ticket_attachments (ticket_id, created_at);

-- Texto vazio permitido na resposta: troca a regra do tamanho do corpo,
-- achada pela definicao (o nome foi dado pelo Postgres na 0027). Rodar de
-- novo troca a regra pela mesma.
DO $$
DECLARE
    regra RECORD;
BEGIN
    FOR regra IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'support_ticket_messages'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%char_length(body)%'
    LOOP
        EXECUTE format('ALTER TABLE support_ticket_messages DROP CONSTRAINT %I', regra.conname);
    END LOOP;
END $$;

ALTER TABLE support_ticket_messages
    ADD CONSTRAINT support_ticket_messages_body_check CHECK (char_length(body) <= 4000);

-- Mesmo acesso da tabela operators, copiado como na 0027 e na 0029.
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
                       'support_ticket_attachments', concedido.papel);
    END LOOP;

    IF (SELECT relrowsecurity FROM pg_class WHERE oid = 'operators'::regclass)
       AND NOT EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = 'operators'::regclass)
    THEN
        ALTER TABLE support_ticket_attachments ENABLE ROW LEVEL SECURITY;
    END IF;
END $$;

COMMIT;

NOTIFY pgrst, 'reload schema';

-- Conferencia (so leitura):
--   SELECT created_at, file_name, content_type, size_bytes, ticket_id IS NOT NULL AS preso
--     FROM support_ticket_attachments ORDER BY created_at DESC LIMIT 20;
--   SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint
--    WHERE conrelid = 'support_ticket_messages'::regclass AND contype = 'c';
