import os

import oracledb


TABLE = "FD_PDF_RULE_EMBEDDINGS"

with oracledb.connect(
    user=os.environ["IAT_IT_USER"],
    password=os.environ["IAT_IT_PASSWORD"],
    dsn=os.environ["IAT_IT_DSN"],
) as connection:
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME')
            FROM dual
        """)
        user, container = cursor.fetchone()

        print("Connected user:", user)
        print("Container:", container)

        if user != "IT_SUPPORT_APP" or container != "FREEPDB1":
            raise RuntimeError(
                "Use the IT_SUPPORT_APP connection in FREEPDB1."
            )

        cursor.execute("""
            SELECT COUNT(*)
            FROM user_tables
            WHERE table_name = :table_name
        """, table_name=TABLE)

        exists = cursor.fetchone()[0] > 0

        if exists:
            print("Table already exists; left unchanged:", TABLE)
        else:
            cursor.execute(f"""
                CREATE TABLE {TABLE} (
                    id NUMBER GENERATED ALWAYS AS IDENTITY
                        PRIMARY KEY,
                    text CLOB NOT NULL,
                    preserved_original_text CLOB,
                    embedding VECTOR(1024, FLOAT32) NOT NULL,
                    metadata CLOB NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    CONSTRAINT fd_pdf_rules_metadata_json
                        CHECK (metadata IS JSON)
                )
            """)
            print("Created:", TABLE)

        cursor.execute(f"""
            SELECT COUNT(*)
            FROM {TABLE}
        """)
        print("Stored rows:", cursor.fetchone()[0])