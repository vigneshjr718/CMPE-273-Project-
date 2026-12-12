import os
from pathlib import Path
import sqlite3
import subprocess
import sys


def test_additive_migration_preserves_existing_orders(tmp_path):
    db=tmp_path/"migration.db"
    env={**os.environ,"ORDER_DATABASE_URL":f"sqlite+aiosqlite:///{db}","ORDER_AUTH_ENABLED":"false"}
    service=Path(__file__).resolve().parents[1]
    def migrate(target):
        subprocess.run([sys.executable,"-m","alembic","upgrade",target],cwd=service,
                       env=env,capture_output=True,text=True,check=True)
    migrate("0001_order")
    with sqlite3.connect(db) as c:
        c.execute("INSERT INTO orders VALUES (?,?,?,?,?,?)",("ord-old","key","fp","PROCESSING",'{}',"2026-12-06"))
    migrate("head");migrate("head")
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT order_id,owner_id FROM orders").fetchall()==[("ord-old",None)]
        assert c.execute("SELECT version_num FROM alembic_version").fetchone()[0] == "0003_sourcing_plans"
        for name in ["customer_sessions","login_flows"]:
            assert c.execute(f"SELECT count(*) FROM {name}").fetchone()[0]==0
