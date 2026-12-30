import time
from contextlib import contextmanager
from typing import Generator

import psycopg
from psycopg import Connection


class PgConnect:
    def __init__(self, host: str, port: int, db_name: str, user: str, pw: str, sslmode: str = "require") -> None:
        self.host = host
        self.port = port
        self.db_name = db_name
        self.user = user
        self.pw = pw
        self.sslmode = sslmode

    def url(self) -> str:
        return """
            host={host}
            port={port}
            dbname={db_name}
            user={user}
            password={pw}
            target_session_attrs=read-write
            sslmode={sslmode}
            connect_timeout=15
        """.format(
            host=self.host,
            port=self.port,
            db_name=self.db_name,
            user=self.user,
            pw=self.pw,
            sslmode=self.sslmode)

    def _connect(self) -> Connection:
        last_error = None
        for attempt in range(3):
            try:
                return psycopg.connect(self.url())
            except psycopg.Error as err:
                last_error = err
                if attempt == 2:
                    break
                time.sleep(2)
        raise last_error

    @contextmanager
    def connection(self) -> Generator[Connection, None, None]:
        conn = self._connect()
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()
