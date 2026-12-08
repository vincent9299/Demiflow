"""Execute bounded, source-defined schema text in its caller's transaction."""
import sqlite3


def execute_schema(db, script):
    """Keep trigger bodies intact without executescript's implicit COMMIT.

    Schema literals put at most one complete statement on each line. SQLite's
    own completeness check handles multi-line statements and trigger bodies;
    no SQL, user data or migrations are inferred from a database version.
    """
    statement = ''
    for line in script.splitlines(keepends=True):
        statement += line
        if sqlite3.complete_statement(statement):
            db.execute(statement)
            statement = ''
    if statement.strip():
        raise ValueError('Incomplete source-defined journal schema')
