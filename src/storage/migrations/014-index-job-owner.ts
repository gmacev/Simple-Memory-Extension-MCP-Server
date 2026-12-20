export const indexJobOwnerSql = `
ALTER TABLE index_jobs ADD COLUMN claim_owner TEXT;

-- Older connected servers requeue long-running jobs by age alone.
-- An owned job must explicitly relinquish its lease when requeued.
CREATE TRIGGER protect_owned_index_job BEFORE UPDATE OF status ON index_jobs
WHEN OLD.status = 'running' AND NEW.status = 'pending' AND NEW.claim_owner IS NOT NULL
BEGIN
  SELECT RAISE(IGNORE);
END;

-- A later claim by an older, still-connected server must not inherit an owner.
CREATE TRIGGER clear_index_job_owner AFTER UPDATE OF status ON index_jobs
WHEN OLD.claim_owner IS NOT NULL AND NEW.status != 'running'
BEGIN
  UPDATE index_jobs SET claim_owner = NULL WHERE id = NEW.id;
END;
`;
