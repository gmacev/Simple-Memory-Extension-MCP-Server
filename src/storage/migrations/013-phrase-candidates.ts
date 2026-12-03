export const phraseCandidatesSql = `
CREATE TABLE memory_phrase_documents (
  id INTEGER PRIMARY KEY,
  revision_id TEXT NOT NULL UNIQUE REFERENCES memory_revisions(id)
);

CREATE VIRTUAL TABLE memory_phrase_fts USING fts5(
  text, content='', tokenize='trigram', detail=none, columnsize=0
);

INSERT INTO memory_phrase_documents(revision_id) SELECT id FROM memory_revisions;
INSERT INTO memory_phrase_fts(rowid, text)
  SELECT d.id, r.searchable_text FROM memory_phrase_documents d
  JOIN memory_revisions r ON r.id = d.revision_id;

CREATE TRIGGER memory_phrase_insert AFTER INSERT ON memory_revisions BEGIN
  INSERT INTO memory_phrase_documents(revision_id) VALUES (new.id);
  INSERT INTO memory_phrase_fts(rowid, text)
    SELECT id, new.searchable_text FROM memory_phrase_documents WHERE revision_id = new.id;
END;

CREATE TRIGGER memory_phrase_delete BEFORE DELETE ON memory_revisions BEGIN
  INSERT INTO memory_phrase_fts(memory_phrase_fts, rowid, text)
    SELECT 'delete', id, old.searchable_text FROM memory_phrase_documents WHERE revision_id = old.id;
  DELETE FROM memory_phrase_documents WHERE revision_id = old.id;
END;

CREATE TRIGGER memory_phrase_update AFTER UPDATE OF searchable_text ON memory_revisions BEGIN
  INSERT INTO memory_phrase_fts(memory_phrase_fts, rowid, text)
    SELECT 'delete', id, old.searchable_text FROM memory_phrase_documents WHERE revision_id = old.id;
  INSERT INTO memory_phrase_fts(rowid, text)
    SELECT id, new.searchable_text FROM memory_phrase_documents WHERE revision_id = new.id;
END;
`;
