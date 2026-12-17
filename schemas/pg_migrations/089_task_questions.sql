-- A question's asking run and the person it is for, which ClickHouse computes from the
-- brief on every insert (its migration 248_tasks_question_columns.sql). Under the Postgres
-- authority the store writes them with the row from its brief (`pg_tasks.create`, the
-- first boot's copy): '' on every task of another kind. A question's brief is never
-- edited, so no transition changes them.
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS q_run_namespace text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS q_run_id text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS q_addressed_to text COLLATE "C" NOT NULL DEFAULT '';

-- A run's questions (server/tasks/store/pg_tasks.py): question.ask's limit of open
-- questions, run.get's list and run.active's open counts, by the run id the brief names.
CREATE INDEX IF NOT EXISTS tasks_question_runs ON loom.tasks (org, q_run_id, created_at, task_id)
    WHERE kind = 'question';
-- A namespace's open questions: its worklist and task.counts' question counts. A heartbeat
-- changes no column either index names, so it stays a HOT update.
CREATE INDEX IF NOT EXISTS tasks_open_questions ON loom.tasks (org, namespace, created_at, task_id)
    WHERE kind = 'question' AND status = 'blocked';
-- The open questions addressed to a person, which task.counts counts apart from a caller's
-- (`pg_tasks.inbox_counts`): of one inbox, or of a namespace's inboxes.
CREATE INDEX IF NOT EXISTS tasks_addressed_inbox
    ON loom.tasks (org, inbox, status, blocked_on, q_addressed_to) INCLUDE (namespace, created_at)
    WHERE kind = 'question' AND status = 'blocked' AND q_addressed_to <> '';
CREATE INDEX IF NOT EXISTS tasks_addressed_namespace
    ON loom.tasks (org, namespace, inbox, status, blocked_on, q_addressed_to) INCLUDE (created_at)
    WHERE kind = 'question' AND status = 'blocked' AND q_addressed_to <> '';
