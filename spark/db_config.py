"""PostgreSQL connection settings shared by the Spark jobs.

Values come from the PG_* environment variables, which docker-compose.yml
fills from .env. User, password and database have no default, so a missing
setting stops the job with a KeyError naming the variable.
"""
import os


def pg_conn():
    """Keyword arguments for psycopg2.connect()."""
    return {
        "host": os.getenv("PG_HOST", "postgres"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "dbname": os.environ["PG_DB"],
        "user": os.environ["PG_USER"],
        "password": os.environ["PG_PASSWORD"],
    }


def jdbc_options(table):
    """Options for a Spark JDBC write to the given table."""
    conn = pg_conn()
    return {
        "url": f"jdbc:postgresql://{conn['host']}:{conn['port']}/{conn['dbname']}",
        "dbtable": table,
        "user": conn["user"],
        "password": conn["password"],
        "driver": "org.postgresql.Driver",
    }
