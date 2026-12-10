from contextlib import closing

from rabbit import cli, consume, database, worker_parser


def main():
    args = worker_parser("Lưu và in thời khóa biểu cho sinh viên").parse_args()
    filename = "timetable-shared.sqlite3" if args.shared else "timetable.sqlite3"
    with closing(database(filename)) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS timetable (
                student_id TEXT NOT NULL,
                course_id TEXT NOT NULL,
                PRIMARY KEY (student_id, course_id)
            )
        """)

        def add_course(event):
            with db:
                db.execute(
                    "INSERT INTO timetable VALUES (?, ?) ON CONFLICT(student_id, course_id) DO NOTHING",
                    (event.student_id, event.course_id),
                )
                courses = db.execute(
                    "SELECT course_id FROM timetable WHERE student_id = ? ORDER BY course_id",
                    (event.student_id,),
                ).fetchall()
            course_list = ", ".join(course_id for (course_id,) in courses)
            print(
                f"[Thời khóa biểu] {event.student_id} | Danh sách môn: {course_list} | id={event.event_id}",
                flush=True,
            )

        consume("Thời khóa biểu", "timetable", add_course, shared=args.shared, limit=args.limit)


if __name__ == "__main__":
    cli(main)
