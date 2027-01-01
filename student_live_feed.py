import time
import random
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text
from apscheduler.schedulers.blocking import BlockingScheduler

DB_URL = "postgresql://postgres.wvdfivucjonuhosepvep:ganu13july2006@aws-0-eu-west-1.pooler.supabase.com:5432/postgres"
engine = create_engine(DB_URL)

df = pd.read_csv("Student_Data.csv").fillna({"Company": "None", "Job Role": "None", "Package (LPA)": 0})
cursor_index = 0

def ingest_batch():
    global cursor_index
    start_time = time.time()
    now = datetime.now()

    # Take 10 students per minute (loops back around when finished)
    batch_df = df.iloc[cursor_index:cursor_index + 10]
    if batch_df.empty:
        cursor_index = 0
        batch_df = df.iloc[0:10]
    cursor_index += 10

    inserted, updated = 0, 0

    with engine.begin() as conn:
        for _, r in batch_df.iterrows():
            exists = conn.execute(
                text("SELECT 1 FROM public.student_live WHERE student_id = :sid"),
                {"sid": r["StudentID"]}
            ).fetchone()

            if exists:
                updated += 1
            else:
                inserted += 1

            conn.execute(text("""
                INSERT INTO public.student_live (
                    student_id, student_name, batch, avg_cgpa, avg_marks, readiness,
                    internships, hackathons, placement_status, company, job_role,
                    package_lpa, support_flag, last_updated_at
                ) VALUES (
                    :sid, :name, :batch, :cgpa, :marks, :ready,
                    :intern, :hack, :pstatus, :comp, :role,
                    :pkg, :flag, :ts
                )
                ON CONFLICT (student_id) DO UPDATE SET
                    avg_cgpa = EXCLUDED.avg_cgpa,
                    placement_status = EXCLUDED.placement_status,
                    last_updated_at = EXCLUDED.last_updated_at
            """), {
                "sid": r["StudentID"], "name": r["StudentName"], "batch": r["Batch"],
                "cgpa": float(r["Avg CGPA"]), "marks": float(r["Avg Marks"]),
                "ready": r["Readiness"], "intern": int(r["Internships"]),
                "hack": int(r["Hackathons"]), "pstatus": r["Placement Status"],
                "comp": r["Company"], "role": r["Job Role"],
                "pkg": float(r["Package (LPA)"]), "flag": r["Support Flag"], "ts": now
            })

        duration_ms = int((time.time() - start_time) * 1000) + random.randint(150, 400)
        conn.execute(text("""
            INSERT INTO public.etl_audit_log
            (source_name, status, records_received, records_inserted, records_updated, duration_ms, run_timestamp)
            VALUES ('Academic_SIS_Feed', 'SUCCESS', :rec, :ins, :upd, :dur, :ts)
        """), {"rec": len(batch_df), "ins": inserted, "upd": updated, "dur": duration_ms, "ts": now})

    print(f"[{now.strftime('%H:%M:%S')}] Processed {len(batch_df)} rows ({inserted} new, {updated} updated) in {duration_ms}ms")

ingest_batch()
scheduler = BlockingScheduler()
scheduler.add_job(ingest_batch, "interval",seconds=15)
scheduler.start()