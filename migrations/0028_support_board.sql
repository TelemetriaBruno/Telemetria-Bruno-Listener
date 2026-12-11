-- ============================================================================
-- Migration 0028: QUADRO interno dos chamados (kanban da equipe).
--
-- Na Central de atendimento, a equipe Bruno move os chamados entre etapas de
-- trabalho e os destina a uma pessoa da equipe. A etapa e interna: o cliente
-- continua acompanhando pela situacao (status), que nao muda quando o cartao
-- anda no quadro. O backend so manda a etapa para a equipe.
--
--   board_stage   entrada | a_fazer | em_andamento | aguardando | concluido
--
-- O responsavel ja existe (assigned_id / assigned_name, 0027); destinar so
-- passa a aceitar outra pessoa da equipe, sem coluna nova.
--
-- Chamados que ja existem recebem a etapa pela situacao, com a mesma conta que
-- o backend usa para linha sem a coluna (stage_from_status), para o quadro nao
-- mudar na hora em que a migration entra:
--   resolvido                           -> concluido
--   em_atendimento, aguardando_cliente  -> em_andamento
--   aberto com responsavel              -> a_fazer
--   aberto sem responsavel              -> entrada
-- A conta so roda quando a coluna e criada: rodar o arquivo de novo nao desfaz
-- o que a equipe moveu.
--
-- Ordem: esta migration ANTES do backend novo. O backend novo sem ela le o
-- quadro (a etapa sai da situacao), mas falha ao gravar uma etapa (mover,
-- destinar, resolver). O backend anterior com ela nao muda nada.
-- ============================================================================

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'support_tickets'
          AND column_name = 'board_stage'
    ) THEN
        ALTER TABLE support_tickets
            ADD COLUMN board_stage TEXT NOT NULL DEFAULT 'entrada'
            CONSTRAINT support_tickets_board_stage_check
            CHECK (board_stage IN ('entrada', 'a_fazer', 'em_andamento', 'aguardando', 'concluido'));

        UPDATE support_tickets
           SET board_stage = CASE
                   WHEN status = 'resolvido' THEN 'concluido'
                   WHEN status IN ('em_atendimento', 'aguardando_cliente') THEN 'em_andamento'
                   WHEN assigned_id IS NOT NULL THEN 'a_fazer'
                   ELSE 'entrada'
               END;
    END IF;
END $$;

COMMIT;

-- O PostgREST guarda o esquema em cache: sem isto ele nao enxerga a coluna
-- nova ate ser reiniciado.
NOTIFY pgrst, 'reload schema';

-- Conferencia (so leitura):
--   SELECT board_stage, status, count(*) FROM support_tickets
--    GROUP BY 1, 2 ORDER BY 1, 2;
