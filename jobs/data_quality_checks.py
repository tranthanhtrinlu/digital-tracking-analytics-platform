import mysql.connector

MYSQL_CONFIG = {
    "host": "localhost",
    "port": 3307,
    "user": "root",
    "password": "root",
    "database": "etl_dw"
}


def get_mysql_connection():
    return mysql.connector.connect(**MYSQL_CONFIG)


def insert_dq_result(check_name, status, total_records, failed_records, message):
    conn = get_mysql_connection()
    cursor = conn.cursor()

    sql = """
    INSERT INTO dq_check_results
    (check_name, status, total_records, failed_records, message)
    VALUES (%s, %s, %s, %s, %s)
    """

    cursor.execute(sql, (check_name, status, total_records, failed_records, message))
    conn.commit()

    cursor.close()
    conn.close()


def check_mysql_fact_not_empty():
    conn = get_mysql_connection()
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM fact_events_hourly_final")
    total = cursor.fetchone()[0]

    status = "PASS" if total > 0 else "FAIL"
    failed = 0 if total > 0 else 1
    message = "MySQL fact table has data" if total > 0 else "MySQL fact table is empty"

    insert_dq_result(
        "mysql_fact_events_not_empty",
        status,
        total,
        failed,
        message
    )

    cursor.close()
    conn.close()


def check_null_custom_track():
    conn = get_mysql_connection()
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM fact_events_hourly_final")
    total = cursor.fetchone()[0]

    cursor.execute("""
        SELECT COUNT(*)
        FROM fact_events_hourly_final
        WHERE custom_track IS NULL OR custom_track = ''
    """)
    failed = cursor.fetchone()[0]

    status = "PASS" if failed == 0 else "FAIL"
    message = "No null custom_track found" if failed == 0 else "Null custom_track found"

    insert_dq_result(
        "custom_track_not_null",
        status,
        total,
        failed,
        message
    )

    cursor.close()
    conn.close()


def main():
    print("[INFO] Running data quality checks...")

    check_mysql_fact_not_empty()
    check_null_custom_track()

    print("[DONE] Data quality checks completed")


if __name__ == "__main__":
    main()