-- The W3C traceparent of the operation that queued the job, so that the job continues its trace.

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS trace_context TEXT;
