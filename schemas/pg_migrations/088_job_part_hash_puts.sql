-- The put that stored a part in the document bucket: an upload job placed there keeps
-- each part as an object named by its put under the job's own prefix
-- (`<document_s3_prefix>-scip/<org>/<namespace>/<placement>/<seq>-<put id>`,
-- server/code/store/index/scip_objects.py), so a re-upload of a seq writes a new object
-- and the row names the one recorded. NULL for a part kept in ClickHouse
-- `loom.code_scip_parts`.
ALTER TABLE loom.job_part_hashes ADD COLUMN IF NOT EXISTS put_id uuid;
