"""Measure of the work that waits in PostgreSQL."""

import psycopg


def measure_backlog(conn: psycopg.Connection) -> dict[str, float]:
    """Count queued jobs and unfinished erasures, with the age in seconds of the oldest of each, and of unnumbered changes."""
    row = conn.execute(
        """
        SELECT j.total, j.age, e.total, e.age, c.age
        FROM (
            SELECT count(*) AS total, COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS age
            FROM jobs WHERE state = 'queued'
        ) j,
        (
            SELECT count(*) AS total, COALESCE(EXTRACT(EPOCH FROM now() - min(decided_at)), 0) AS age
            FROM erasures WHERE physical_state IN ('pending', 'running')
        ) e,
        (
            SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(made_at)), 0) AS age
            FROM changes WHERE commit_seq IS NULL
        ) c
        """
    ).fetchone()
    names = ("jobs_queued", "jobs_oldest_seconds", "erasures_unfinished", "erasures_oldest_seconds", "changes_oldest_seconds")
    return {name: float(value) for name, value in zip(names, row, strict=True)}
