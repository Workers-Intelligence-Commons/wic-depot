"""How the files of this folder were made, with the code of their time:

- temoin.sqlite.zst and answers.json: a depot of format 16 and what
  depot.api answered over it, made by the code from before the depot had a
  repository of its own (the depot was then a package beside its callers).
  Its log was folded into the file, which holds the same rows.
- temoin.sqlite.jobs.zst: the queue of the web app of commit 58c684e over a
  copy of that depot, with three writes a person confirmed: one queued by a
  condition, one queued by ids, and one a stop cut while it ran.

Run in a checkout of 58c684e, it makes the queue again:

    uv run python PATH/make.py FOLDER_WITH_temoin.sqlite
"""

import sys
from pathlib import Path

from depot import Declaration, Depot
from depot.filters import Filter
from depot_app.jobs import Jobs, connected
from depot_app.web.routes import STATUSES, decide_texts

if __name__ == "__main__":
    address = str(Path(sys.argv[1]) / "temoin.sqlite")
    me = Declaration("Ada Writer", "ada@example.org", True)
    ids = [row["id"] for row in Depot.view(address).rows("SELECT id FROM texts ORDER BY id")]
    jobs = Jobs(address, STATUSES)
    asked = (("refused", Filter(where="length(text) > 1000000")), ("refused", Filter(ids=tuple(ids[:3]))),
             ("admitted", Filter(tags=("en",))))
    made = [jobs.add("write", f"write {n}", decide_texts, status, selection, me, None, False, False)["id"]
            for n, (status, selection) in enumerate(asked)]
    with connected(jobs.path, write=True) as con:
        con.execute("UPDATE jobs SET state = 'running' WHERE id = ?", (made[2],))
