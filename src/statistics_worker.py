from contextlib import closing

from rabbit import cli, consume, database, worker_parser


def main():
    args = worker_parser("Đếm số sinh viên khác nhau trong từng môn", allow_shared=False).parse_args()
    with closing(database("statistics.sqlite3")) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS students_by_course (
                course_id TEXT NOT NULL,
                student_id TEXT NOT NULL,
                PRIMARY KEY (course_id, student_id)
            )
        """)

        def count_students(event):
            with db:
                db.execute(
                    "INSERT INTO students_by_course VALUES (?, ?) ON CONFLICT(course_id, student_id) DO NOTHING",
                    (event.course_id, event.student_id),
                )
                count = db.execute(
                    "SELECT COUNT(*) FROM students_by_course WHERE course_id = ?", (event.course_id,)
                ).fetchone()[0]
            print(f"[Thống kê] Sĩ số {event.course_id}: {count} | id={event.event_id}", flush=True)

        consume("Thống kê", "statistics", count_students, limit=args.limit)


if __name__ == "__main__":
    cli(main)
