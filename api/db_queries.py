from datetime import datetime, timezone


def create_run(conn, user_id: int) -> int:
    """Create a new pipeline_runs row owned by user_id. Returns the new id."""
    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT INTO pipeline_runs (triggered_by, user_id) VALUES ('ui', %s) RETURNING id",
            (user_id,),
        )
        run_id = cur.fetchone()[0]
        conn.commit()
        return run_id
    finally:
        cur.close()


def update_run(conn, run_id: int, **fields):
    if not fields:
        return
    set_clause = ', '.join(f'{k} = %s' for k in fields)
    values = list(fields.values()) + [run_id]
    cur = conn.cursor()
    try:
        cur.execute(
            f'UPDATE pipeline_runs SET {set_clause} WHERE id = %s',
            values
        )
        conn.commit()
    finally:
        cur.close()


def get_runs(conn, user_id: int | None = None, limit: int = 20) -> list[dict]:
    """List recent runs. When user_id is given, filter to that user only."""
    cur = conn.cursor()
    try:
        if user_id is None:
            cur.execute(
                '''SELECT id, started_at, finished_at, status, inserted,
                          skipped_geo, skipped_dupe, total_leads, error_message,
                          triggered_by, cost, user_id
                   FROM pipeline_runs
                   ORDER BY started_at DESC
                   LIMIT %s''',
                (limit,)
            )
        else:
            cur.execute(
                '''SELECT id, started_at, finished_at, status, inserted,
                          skipped_geo, skipped_dupe, total_leads, error_message,
                          triggered_by, cost, user_id
                   FROM pipeline_runs
                   WHERE user_id = %s
                   ORDER BY started_at DESC
                   LIMIT %s''',
                (user_id, limit)
            )
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        return [dict(zip(cols, row)) for row in rows]
    finally:
        cur.close()


def get_run_owner(conn, run_id: int) -> int | None:
    """Return the user_id that owns a given run, or None if the run doesn't exist."""
    cur = conn.cursor()
    try:
        cur.execute('SELECT user_id FROM pipeline_runs WHERE id = %s', (run_id,))
        row = cur.fetchone()
        return row[0] if row else None
    finally:
        cur.close()


def get_stats(conn, user_id: int | None = None) -> dict:
    """Lead counts. When user_id is given, scoped to that user."""
    cur = conn.cursor()
    try:
        if user_id is None:
            where_clause = ''
            params: tuple = ()
        else:
            where_clause = 'WHERE user_id = %s'
            params = (user_id,)

        cur.execute(f'SELECT COUNT(*) FROM smb_leads {where_clause}', params)
        total = cur.fetchone()[0]

        cur.execute(
            f'''SELECT industry, COUNT(*) AS count
                FROM smb_leads {where_clause}
                GROUP BY industry
                ORDER BY count DESC''',
            params,
        )
        by_industry = [
            {'industry': row[0], 'count': row[1]}
            for row in cur.fetchall()
        ]

        cur.execute(
            f'''SELECT COALESCE(ownership_type, 'Unknown') AS ownership_type,
                       COUNT(*) AS count
                FROM smb_leads {where_clause}
                GROUP BY ownership_type
                ORDER BY count DESC''',
            params,
        )
        by_ownership = [
            {'ownership_type': row[0], 'count': row[1]}
            for row in cur.fetchall()
        ]

        return {
            'total_leads': total,
            'by_industry': by_industry,
            'by_ownership_type': by_ownership,
        }
    finally:
        cur.close()


def get_leads_by_run_id(conn, run_id: int, user_id: int | None = None) -> list[dict]:
    """Fetch all leads for a given pipeline run. Optionally enforces ownership."""
    cur = conn.cursor()
    try:
        if user_id is None:
            cur.execute(
                'SELECT * FROM smb_leads WHERE run_id = %s ORDER BY id',
                (run_id,),
            )
        else:
            cur.execute(
                'SELECT * FROM smb_leads WHERE run_id = %s AND user_id = %s ORDER BY id',
                (run_id, user_id),
            )
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        return [dict(zip(cols, row)) for row in rows]
    finally:
        cur.close()
