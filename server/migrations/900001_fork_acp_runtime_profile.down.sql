-- Refuse to strand generic ACP profiles behind a constraint that can no
-- longer represent them. Operators must remove or migrate those rows before
-- rolling the fork extension back.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM runtime_profile WHERE protocol_family = 'acp') THEN
        RAISE EXCEPTION 'cannot roll back generic ACP support while runtime_profile rows use protocol_family=acp';
    END IF;
END
$$;

ALTER TABLE runtime_profile DROP CONSTRAINT IF EXISTS runtime_profile_protocol_family_check;

ALTER TABLE runtime_profile ADD CONSTRAINT runtime_profile_protocol_family_check
    CHECK (protocol_family IN (
        'claude',
        'codebuddy',
        'codex',
        'copilot',
        'opencode',
        'openclaw',
        'hermes',
        'pi',
        'cursor',
        'kimi',
        'kiro',
        'antigravity',
        'qoder',
        'qoderclicn',
        'traecli',
        'deveco',
        'grok',
        'qwen'
    )) NOT VALID;
