# Copyright 2022 Cloudera Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Spark Livy session integration."""

from __future__ import annotations

import json
import time
import threading
import requests

from types import TracebackType
from typing import Any, Dict, Optional, Union, Tuple, List, Set, Hashable

from dbt.adapters.exceptions import FailedToConnectError
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.events.logging import AdapterLogger
from dbt.utils import DECIMALS

from datetime import datetime


logger = AdapterLogger("Spark")
NUMBERS = DECIMALS + (int, float)

DEFAULT_POLL_WAIT = 0.1

# Доп. защита, чтобы не приаттачить одну и ту же Livy-сессию на разные слоты
USED_LIVY_SESSIONS: Set[str] = set()


class LivySession:
    def __init__(
        self,
        connect_url: str,
        auth: Any,
        headers: Dict[str, Any],
        verify_ssl_certificate: Optional[bool],
        http: requests.Session,
    ) -> None:
        self.connect_url: str = connect_url
        self.auth = auth
        self.headers = headers
        self.session_id: Optional[str] = None
        self.verify_ssl_certificate = verify_ssl_certificate
        self.http: requests.Session = http

    def __enter__(self) -> "LivySession":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: Exception | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        self.delete_session()
        return True

    def create_session(self, data: Dict[str, Any]) -> str:
        response = None
        try:
            response = self.http.post(
                self.connect_url + "/sessions",
                data=json.dumps(data),
            )
            response.raise_for_status()
        except requests.exceptions.ConnectionError as c_err:
            print("Connection Error :", c_err)
        except requests.exceptions.HTTPError as h_err:
            print("Http Error: ", h_err)
        except requests.exceptions.Timeout as t_err:
            print("Timeout Error: ", t_err)
        except requests.exceptions.RequestException as a_err:
            print("Authorization Error: ", a_err)

        if response is None:
            raise Exception("Invalid response from livy server")

        self.session_id = None
        try:
            self.session_id = str(response.json()["id"])
        except requests.exceptions.JSONDecodeError as json_err:
            raise Exception("Json decode error to get session_id") from json_err

        # Wait for started state
        while True:
            res = self.http.get(
                self.connect_url + "/sessions/" + self.session_id + "/state",
            ).json()

            if res.get("state") == "idle":
                break
            if res.get("state") == "dead":
                print("ERROR, cannot create a livy interactive session")
                raise FailedToConnectError("failed to connect")

            time.sleep(DEFAULT_POLL_WAIT)

        logger.debug(f"Creating new livy session: {self.session_id}")

        return self.session_id

    def delete_session(self) -> None:
        logger.debug(f"Closing the livy session: {self.session_id}")

        try:
            _ = self.http.delete(
                f"{self.connect_url}/sessions/{self.session_id}",
            )
        except Exception as ex:
            logger.error(f"Unable to close the livy session {self.session_id}, error: {ex}")

    def is_valid_session(self) -> bool:
        res = self.http.get(
            f"{self.connect_url}/sessions/{self.session_id}/state",
        ).json()

        if res.get("state") in ["not_started", "starting"]:
            time.sleep(2 * DEFAULT_POLL_WAIT)

        return res.get("state") in ["not_started", "starting", "idle", "busy"]


# cursor object - wrapped for livy API
class LivyCursor:
    """
    Mock a pyodbc cursor.

    Source
    ------
    https://github.com/mkleehammer/pyodbc/wiki/Cursor
    """

    def __init__(
        self,
        connect_url: str,
        session_id: Optional[str],
        auth: Any,
        headers: Dict[str, Any],
        verify_ssl_certificate: Optional[bool],
        http: requests.Session,
    ) -> None:
        self._rows: Optional[List[Any]] = None
        self._schema: Any = None
        self.connect_url = connect_url
        self.session_id = session_id
        self.auth = auth
        self.headers = headers
        self.verify_ssl_certificate = verify_ssl_certificate
        self.http: requests.Session = http

    def __enter__(self) -> "LivyCursor":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: Exception | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        self.close()
        return True

    @property
    def description(self) -> List[Tuple[str, str, None, None, None, None, bool]]:
        if self._schema is None:
            description: List[Tuple[str, str, None, None, None, None, bool]] = list()
        else:
            description = [
                (
                    field["name"],
                    field["type"],
                    None,
                    None,
                    None,
                    None,
                    field.get("nullable", True),
                )
                for field in self._schema
            ]
        return description

    def close(self) -> None:
        self._rows = None

    def _submitLivyCode(self, code: str) -> "requests.models.Response":
        data = {"code": code}
        res = self.http.post(
            f"{self.connect_url}/sessions/{self.session_id}/statements",
            data=json.dumps(data),
        )
        return res

    def _getLivySQL(self, sql: str) -> str:
        return sql

    def _getLivyResult(self, res_obj: "requests.models.Response") -> Dict[Any, Any]:
        json_res = res_obj.json()

        while True:
            res = self.http.get(
                f"{self.connect_url}/sessions/{self.session_id}/statements/{repr(json_res['id'])}",
            ).json()

            if res.get("state") == "available":
                return res
            time.sleep(DEFAULT_POLL_WAIT)

    def execute(self, sql: str, *parameters: Any) -> None:
        if len(parameters) > 0:
            sql = sql % parameters

        res = self._getLivyResult(self._submitLivyCode(self._getLivySQL(sql)))

        if res["output"]["status"] == "ok":
            values = res["output"]["data"]["application/json"]
            if len(values) >= 1:
                self._rows = values["data"]
                self._schema = values["schema"]["fields"]
            else:
                self._rows = []
                self._schema = []
        else:
            self._rows = None
            self._schema = None
            raise DbtRuntimeError("Error while executing query: " + res["output"]["evalue"])

    def fetchall(self) -> Optional[List[Tuple]]:
        return self._rows

    def fetchone(self) -> Optional[Tuple]:
        if self._rows is not None and len(self._rows) > 0:
            row = self._rows.pop(0)
        else:
            row = None
        return row


class LivyConnection:
    """
    Mock a pyodbc connection.

    Source
    ------
    https://github.com/mkleehammer/pyodbc/wiki/Connection
    """

    def __init__(
        self,
        connect_url: str,
        session_id: Optional[str],
        auth: Any,
        headers: Dict[str, Any],
        session_params: Dict[str, Any],
        verify_ssl_certificate: Optional[bool],
        http: requests.Session,
        session_manager: Optional["LivyConnectionManager"] = None,
        pool_slot: Optional[int] = None,
        lease_owner_thread_id: Optional[Hashable] = None,
    ) -> None:
        self.connect_url: str = connect_url
        self.session_id: Optional[str] = session_id
        self.auth: Any = auth
        self.headers: Dict[str, Any] = headers
        self.session_params: Dict[str, Any] = session_params
        self.verify_ssl_certificate: Optional[bool] = verify_ssl_certificate
        self.http: requests.Session = http

        self._cursor: "LivyCursor" = LivyCursor(
            self.connect_url,
            self.session_id,
            self.auth,
            self.headers,
            self.verify_ssl_certificate,
            http=self.http,
        )

        self.session_manager: Optional["LivyConnectionManager"] = session_manager
        self.pool_slot: Optional[int] = pool_slot
        self.lease_owner_thread_id: Optional[Hashable] = lease_owner_thread_id
        self._closed: bool = False

    def get_session_id(self) -> Optional[str]:
        return self.session_id

    def get_auth(self) -> Any:
        return self.auth

    def get_headers(self) -> Dict[str, str]:
        return self.headers

    def get_connect_url(self) -> str:
        return self.connect_url

    def cursor(self) -> "LivyCursor":
        return self._cursor

    def close(self) -> None:
        logger.debug("Connection.close()")

        if self._closed:
            return
        self._closed = True

        try:
            self._cursor.close()
        finally:
            # ВАЖНО: release слота пула
            if (
                self.session_manager is not None
                and self.pool_slot is not None
                and self.lease_owner_thread_id is not None
            ):
                self.session_manager.release(self.lease_owner_thread_id, self.pool_slot)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: Exception | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        self.close()
        return True


class LivyConnectionManager:
    """
    НАСТОЯЩИЙ пул Livy SQL sessions.

    - pool_size слотов: slot -> отдельная LivySession (и свой session_id)
    - sticky выдача слота на dbt thread_id + refs (реентерабельные connect/close внутри потока)
    - отдельный requests.Session на слот (без гонок по headers/auth)
    """

    def __init__(self, pool_size: int = 1, keep_session_alive: bool = True) -> None:
        self.pool_size = max(int(pool_size or 1), 1)
        self.keep_session_alive = bool(keep_session_alive)

        self._lock = threading.Lock()

        self._sessions_by_slot: Dict[int, LivySession] = {}
        self._http_by_slot: Dict[int, requests.Session] = {}

        # thread_id -> {"slot": int, "refs": int}
        self._thread_lease: Dict[Hashable, Dict[str, int]] = {}

    def _get_or_create_http_session_for_slot(
        self,
        slot: int,
        auth: Any,
        headers: Dict[str, Any],
        verify_ssl_certificate: Optional[bool],
    ) -> requests.Session:
        http = self._http_by_slot.get(slot)
        if http is None:
            http = requests.Session()
            self._http_by_slot[slot] = http

        http.auth = auth
        http.headers.clear()
        http.headers.update(headers)
        http.verify = verify_ssl_certificate
        return http

    def _pick_slot_for_thread(self, thread_id: Hashable) -> int:
        lease = self._thread_lease.get(thread_id)
        if lease is not None:
            lease["refs"] += 1
            return int(lease["slot"])

        # сначала — свободный слот (пока не заняли все)
        used_slots = {v["slot"] for v in self._thread_lease.values()}
        for slot in range(self.pool_size):
            if slot not in used_slots:
                self._thread_lease[thread_id] = {"slot": slot, "refs": 1}
                return slot

        # потоков больше, чем слотов → шарим (но минимум pool_size разных потоков будут на разных слотах)
        slot = hash(thread_id) % self.pool_size
        self._thread_lease[thread_id] = {"slot": slot, "refs": 1}
        return slot

    def release(self, thread_id: Hashable, slot: int) -> None:
        with self._lock:
            lease = self._thread_lease.get(thread_id)
            if lease is None:
                return
            if int(lease["slot"]) != int(slot):
                return

            lease["refs"] -= 1
            if lease["refs"] <= 0:
                self._thread_lease.pop(thread_id, None)

    def _taken_session_ids(self) -> Set[str]:
        ids: Set[str] = set()
        for s in self._sessions_by_slot.values():
            if s.session_id is not None:
                ids.add(str(s.session_id))
        return ids

    def connect(
        self,
        connect_url: str,
        user: Any,
        password: Any,
        auth_type: Optional[str],
        session_params: Dict[str, Any],
        verify_ssl_certificate: Optional[bool],
        thread_id: Optional[Hashable] = None,
    ) -> "LivyConnection":
        logger.debug("Using HTTP auth")
        auth = requests.auth.HTTPBasicAuth(user, password)

        data: Dict[str, Any] = {"kind": "sql", "conf": session_params}
        if user:
            data["proxyUser"] = user

        headers = {"Content-Type": "application/json"}

        if thread_id is None:
            thread_id = threading.get_ident()

        with self._lock:
            slot = self._pick_slot_for_thread(thread_id)
            http = self._get_or_create_http_session_for_slot(slot, auth, headers, verify_ssl_certificate)

            session = self._sessions_by_slot.get(slot)

            if session is None:
                session = LivySession(connect_url, auth, headers, verify_ssl_certificate, http=http)

                existing_id = self._find_existing_session(
                    connect_url, http, user, exclude_ids=self._taken_session_ids()
                )
                if existing_id is not None:
                    logger.debug(f"Attaching to existing livy session: {existing_id}")
                    session.session_id = existing_id
                else:
                    session.create_session(data)

                self._sessions_by_slot[slot] = session

            else:
                # URL поменялся — пересоздадим слот
                if session.connect_url != connect_url:
                    try:
                        session.delete_session()
                    except Exception:
                        pass

                    session = LivySession(connect_url, auth, headers, verify_ssl_certificate, http=http)
                    existing_id = self._find_existing_session(
                        connect_url, http, user, exclude_ids=self._taken_session_ids()
                    )
                    if existing_id is not None:
                        session.session_id = existing_id
                    else:
                        session.create_session(data)

                    self._sessions_by_slot[slot] = session

                # Сессия невалидна — реаттачим/создаём
                elif session.is_valid_session() is False:
                    existing_id = self._find_existing_session(
                        connect_url, http, user, exclude_ids=self._taken_session_ids()
                    )
                    if existing_id is not None:
                        logger.debug(f"Re-attaching to existing livy session: {existing_id}")
                        session.session_id = existing_id
                    else:
                        session.create_session(data)

            sid = session.session_id
            if sid is not None:
                USED_LIVY_SESSIONS.add(str(sid))

            logger.debug(f"Spark adapter: [LIVY POOL] thread_id={thread_id}, slot={slot}, session_id={sid}")

            return LivyConnection(
                connect_url=connect_url,
                session_id=session.session_id,
                auth=auth,
                headers=headers,
                session_params=session_params,
                verify_ssl_certificate=verify_ssl_certificate,
                http=http,
                session_manager=self,
                pool_slot=slot,
                lease_owner_thread_id=thread_id,
            )

    def delete_session(self) -> None:
        """
        cleanup_connections() адаптера вызывает это.
        keep_session_alive=True  -> НЕ удаляем Livy sessions на сервере, только чистим локально.
        keep_session_alive=False -> удаляем Livy sessions на сервере.
        """
        with self._lock:
            if not self.keep_session_alive:
                for slot, session in list(self._sessions_by_slot.items()):
                    sid = session.session_id
                    try:
                        session.delete_session()
                    except Exception as ex:
                        logger.error(f"Unable to close the livy session {sid} in slot {slot}, error: {ex}")
                    if sid is not None:
                        USED_LIVY_SESSIONS.discard(str(sid))

            self._sessions_by_slot.clear()

            for http in self._http_by_slot.values():
                try:
                    http.close()
                except Exception:
                    pass
            self._http_by_slot.clear()

            self._thread_lease.clear()

    def _find_existing_session(
        self,
        connect_url: str,
        http: requests.Session,
        user: Any,
        exclude_ids: Optional[Set[str]] = None,
    ) -> Optional[str]:
        exclude_ids = exclude_ids or set()

        try:
            res = http.get(connect_url + "/sessions")
            res.raise_for_status()
        except Exception as ex:
            logger.debug(f"Unable to list Livy sessions for reuse: {ex}")
            return None

        body = res.json()
        sessions = body.get("sessions", [])

        for s in sessions:
            # Только sql-сессии
            if s.get("kind") != "sql":
                continue

            state = s.get("state")
            if state not in ("idle", "busy", "starting", "not_started"):
                continue

            sid = str(s.get("id"))
            if not sid:
                continue

            # Не брать уже занятые сессии (локально)
            if sid in exclude_ids or sid in USED_LIVY_SESSIONS:
                continue

            # Фильтр по пользователю
            proxy_user = s.get("proxyUser") or s.get("owner")
            if proxy_user and user and str(proxy_user) != str(user):
                continue

            return sid

        return None


class LivySessionConnectionWrapper(object):
    """Connection wrapper for the livy session connection method."""

    def __init__(self, handle: "LivyConnection") -> None:
        self.handle: LivyConnection = handle
        self._cursor: Optional[LivyCursor] = None

    def cursor(self) -> "LivySessionConnectionWrapper":
        self._cursor = self.handle.cursor()
        return self

    def cancel(self) -> None:
        logger.debug("NotImplemented: cancel")

    def close(self) -> None:
        self.handle.close()

    def rollback(self, *args: Any, **kwargs: Any) -> None:
        logger.debug("NotImplemented: rollback")

    def fetchall(self) -> Optional[List[Tuple]]:
        if self._cursor is not None:
            return self._cursor.fetchall()
        else:
            return None

    def execute(self, sql: str, bindings: Optional[List[Any]] = None) -> None:
        if sql.strip().endswith(";"):
            sql = sql.strip()[:-1]

        if self._cursor is not None:
            if bindings is None:
                self._cursor.execute(sql)
            else:
                bindings = [self._fix_binding(binding) for binding in bindings]
                self._cursor.execute(sql, *bindings)

    @property
    def description(self) -> Optional[List[Tuple[str, str, None, None, None, None, bool]]]:
        if self._cursor is not None:
            return self._cursor.description
        else:
            return None

    @classmethod
    def _fix_binding(cls, value: Any) -> Union[float, str]:
        """Convert complex datatypes to primitives that can be loaded by the Spark driver"""
        if isinstance(value, NUMBERS):
            return float(value)
        elif isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        else:
            return value
