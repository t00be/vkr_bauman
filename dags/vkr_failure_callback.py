"""Telegram failure alerts adapted from the original Airflow callback."""
from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
import hashlib
import html
import json
import logging
import os
from typing import Any, Optional
from urllib.parse import quote, urlsplit, urlunsplit

import pendulum
import requests
from airflow.models import Variable
from airflow.utils.session import create_session
from sqlalchemy import text

LOGGER = logging.getLogger(__name__)


class MessengerFailureCallback:
    """Telegram alerts, throttling and digest routing for the local Airflow stand."""
    USE_AIRFLOW_OWNER = True
    AIRFLOW_URL_VARIABLE = "webserver_url_callback"
    TELEGRAM_BOT_TOKEN_VARIABLE = "telegram_bot_token"
    TELEGRAM_CHAT_ID_VARIABLE = "telegram_chat_id"
    TELEGRAM_TOPIC_ID_VARIABLE = "telegram_topic_id"
    IGNORED_OWNER_VALUES = ("airflow",)
    THROTTLE_SECONDS = 60 * 60
    REQUEST_TIMEOUT = 15
    ENVIRONMENT_LABEL = "ВКР"
    DIGEST_FAIL_SHARE_THRESHOLD = 0.01
    DIGEST_SHARE_WINDOW_DAYS = 60
    DIGEST_SHARE_CACHE_TTL_SECONDS = 24 * 60 * 60
    DIGEST_INTERVAL_HOURS = 0
    DIGEST_EVENTS_VARIABLE = "alert_digest_events_{messenger}"
    DIGEST_BATCH_START_VARIABLE = "alert_digest_batch_start_{messenger}"
    DIGEST_MAX_EVENTS = 200
    DIGEST_TIMEZONE = "Europe/Moscow"
    TELEGRAM_API_BASE_URL = "https://api.telegram.org"

    def __init__(self, additional_usernames: Optional[Iterable[str]] = None) -> None:
        """
        Сохраняет дополнительные логины для упоминания в уведомлении.

        Parameters
        ----------
        additional_usernames : Optional[Iterable[str]]
            Дополнительные логины пользователей. Они добавляются к owner из Airflow.
            Если owner и дополнительный логин совпадают, дубликат будет удалён.
        """
        # Сразу чистим список, чтобы дальше по коду работать уже с нормализованными значениями.
        self.additional_usernames = self._prepare_usernames(additional_usernames or [])

    def __call__(self, context, reason=""):
        task = context.get("ti") or context.get("task_instance")
        logger = self._get_logger(context)
        if task is None or not self._is_final_failure(task, logger):
            return
        credentials = (self.TELEGRAM_BOT_TOKEN_VARIABLE, self.TELEGRAM_CHAT_ID_VARIABLE)
        if not all(self._get_variable_value(key, required=False, description=key) for key in credentials):
            logger.warning("Telegram credentials are not configured")
            return
        data = self._build_notification_context(task, context)
        data["reason"] = reason
        hours = int(self._variable_get("telegram_digest_interval_hours", self.DIGEST_INTERVAL_HOURS))
        if hours > 0 and self._is_digest_dag(task.dag_id, logger):
            try:
                self._accumulate_digest_event("telegram", data, hours, logger)
                return
            except Exception:
                logger.exception("Digest unavailable; sending individual notification")
        return self._send_via_messenger("telegram", data, logger)

    def _get_logger(self, context):
        """
        Возвращает логгер task instance или запасной логгер модуля.

        Parameters
        ----------
        context : dict
            Контекст Airflow, из которого можно достать `task_instance`.
        """
        task_instance = None
        if context:
            task_instance = context.get("task_instance") or context.get("ti")

        if task_instance is not None and hasattr(task_instance, "log"):
            return task_instance.log

        return LOGGER

    @staticmethod
    def _utc_now() -> datetime:
        """
        Возвращает текущее время в UTC.

        Отдельный метод нужен, чтобы в тестах подменять «сейчас» без мока самого
        класса datetime. В боевом коде — обычный datetime.now(timezone.utc).
        """
        return datetime.now(timezone.utc)

    def _is_final_failure(self, task, logger) -> bool:
        """
        Определяет, финальное ли это падение задачи.

        Пропускаем:
        1. state == "up_for_retry" — промежуточная попытка (state —
           enum, сравниваем по суффиксу).
        2. state отсутствует — снимок dag-processor (state mismatch / heartbeat /
           stuck-in-queued): поля state в снимке нет, решение платформы берём
           живым запросом из airflow_db — up_for_retry → молчим, failed →
           шлём. Живой state «в полёте» или БД недоступна — шлём только при
           try_number > max_tries (финал = max_tries + 1); чисел нет — fail-open.

        Остальное — финал, шлём (fail-open).
        """
        state = str(getattr(task, "state", None) or "").strip().lower()

        if state.endswith("up_for_retry"):
            logger.info("[FINAL-ONLY] Пропускаю промежуточную попытку %s.%s (state=%s): задача уйдёт на ретрай, "
                        "алерт не шлю",
                        getattr(task, "dag_id", "?"),
                        getattr(task, "task_id", "?"),
                        state)
            return False

        if not state:
            live_state = self._query_live_task_state(task=task, logger=logger)
            if live_state is not None:
                if live_state.endswith("up_for_retry"):
                    logger.info("[FINAL-ONLY] Снимок без state, живой state=%s: задача в ретрае, алерт не шлю",
                                live_state)
                    return False
                if live_state.endswith("failed"):
                    logger.info("[FINAL-ONLY] Снимок без state, живой state=%s: финал, алерт шлю", live_state)
                    return True
            # Живой state «в полёте» (running/queued/…) или БД недоступна:
            # решение платформы неизвестно — fallback на числа снимка.
            try:
                try_number = int(getattr(task, "try_number", 0) or 0)
                max_tries = int(getattr(task, "max_tries", 0) or 0)
            except (TypeError, ValueError):
                try_number = max_tries = 0
            if try_number > 0 and max_tries > 0:
                if try_number > max_tries:
                    logger.info("[FINAL-ONLY] Снимок без state, живого решения нет: try %s > max_tries %s — финал "
                                "гарантирован, алерт шлю",
                                try_number,
                                max_tries)
                    return True
                logger.info("[FINAL-ONLY] Снимок без state, живого решения нет: try %s <= max_tries %s — решение "
                            "платформы неизвестно, алерт не шлю",
                            try_number,
                            max_tries)
                return False
            # Чисел нет и живого state нет — fail-open.
            logger.info("[FINAL-ONLY] Снимок без state и без try_number/max_tries — fail-open, алерт шлю")

        return True

    def _query_live_task_state(self, task, logger):
        try:
            with create_session() as session:
                return session.execute(text("SELECT state FROM task_instance WHERE dag_id=:dag AND task_id=:task "
                                            "AND run_id=:run AND map_index=:idx"),
                                       {"dag": task.dag_id,
                                        "task": task.task_id,
                                        "run": task.run_id,
                                        "idx": getattr(task, "map_index", -1)}).scalar()
        except Exception:
            logger.exception("Could not read task state")
            return None

    def _is_digest_dag(self, dag_id: str, logger) -> bool:
        """
        Решает, алертится ли DAG сводкой: доля failed dag_run за
        DIGEST_SHARE_WINDOW_DAYS дней не выше DIGEST_FAIL_SHARE_THRESHOLD.

        Доля берётся из кэша (Variable, TTL DIGEST_SHARE_CACHE_TTL_SECONDS) или
        считается запросом к таблице dag_run. При любой ошибке расчёта или
        сомнительной БД — fail-open: DAG алертится точечно, как до задачи,
        и сомнительный результат не кэшируется.
        """
        share = self._get_cached_digest_share(dag_id)
        if share is None:
            try:
                share = self._query_dag_failure_share(dag_id)
            except Exception:
                logger.exception("[СВОДКА] Не удалось посчитать долю падений %s за %s дней; отправляю точечный "
                                 "алерт (fail-open)",
                                 dag_id,
                                 self.DIGEST_SHARE_WINDOW_DAYS)
                return False
            if share is None:
                # Запусков за окно нет (или start_date NULL) — не кэшируем и не гадаем.
                logger.warning("[СВОДКА] %s: нет запусков за %s дней, отправляю точечный алерт (fail-open)",
                               dag_id,
                               self.DIGEST_SHARE_WINDOW_DAYS)
                return False
            try:
                cache_value = f"{share}|{self._utc_now().isoformat()}"
                Variable.set(self._variable_key("alert_digest_share_", dag_id), cache_value)
            except Exception:
                logger.exception("[СВОДКА] Не удалось закэшировать долю падений %s", dag_id)

        # Decision Rule задачи: DAG на границе порога 1% — включается в сводку.
        is_digest = share <= self.DIGEST_FAIL_SHARE_THRESHOLD
        logger.info("[СВОДКА] %s: доля падений %.3f%% за %s дней -> %s",
                    dag_id,
                    share * 100,
                    self.DIGEST_SHARE_WINDOW_DAYS,
                    "сводка" if is_digest else "точечный алерт")
        return is_digest

    @staticmethod
    def _variable_get(key: str, default=None):
        return Variable.get(key, default_var=default)

    def _get_cached_digest_share(self, dag_id: str) -> Optional[float]:
        """
        Читает кэш доли падений DAG'а из Variable (`share|iso_timestamp`).

        Возвращает None, если кэша нет, он повреждён, устарел (старше TTL)
        или Variable недоступна.
        """
        try:
            raw_value = str(self._variable_get(self._variable_key("alert_digest_share_", dag_id), "") or "").strip()
        except Exception:
            return None
        if not raw_value:
            return None

        try:
            share_part, _, timestamp_part = raw_value.partition("|")
            share = float(share_part.strip())
            timestamp = datetime.fromisoformat(timestamp_part.strip())
        except (TypeError, ValueError):
            return None

        # Старый кэш или ручная запись может быть без tz — считаем его UTC.
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        if (self._utc_now() - timestamp).total_seconds() >= self.DIGEST_SHARE_CACHE_TTL_SECONDS:
            return None
        return share

    def _query_dag_failure_share(self, dag_id):
        since = self._utc_now() - timedelta(days=self.DIGEST_SHARE_WINDOW_DAYS)
        with create_session() as session:
            total, failed = session.execute(text("SELECT count(*), count(*) FILTER (WHERE state='failed') FROM dag_run "
                                                 "WHERE dag_id=:dag AND start_date>=:since"),
                                            {"dag": dag_id, "since": since}).one()
        return failed / total if total else None

    def _accumulate_digest_event(self,
                                 messenger: str,
                                 notification_context: dict[str, Any],
                                 interval_hours: int,
                                 logger) -> None:
        """
        Добавляет событие в батч дайджеста канала и при истечении интервала отправляет батч.

        Порядок важен: сначала отправляем батч, чей возраст достиг интервала, и только
        потом кладём текущее событие в свежий батч — сводка содержит накопленное за
        прошлый интервал, а новое событие копится в следующий.
        """
        events_variable = self.DIGEST_EVENTS_VARIABLE.format(messenger=messenger)
        batch_start_variable = self.DIGEST_BATCH_START_VARIABLE.format(messenger=messenger)

        events, batch_start = self._load_digest_batch(events_variable, batch_start_variable)
        now = self._utc_now()

        # Батч старше интервала — отправляем накопленное одним сообщением.
        flushed_keys: set[str] = set()
        if batch_start is not None and (now - batch_start).total_seconds() >= interval_hours * 3600:
            self._send_digest(messenger=messenger, events=events, interval_hours=interval_hours, logger=logger)
            flushed_keys = {item.get("key") for item in events}
            events, batch_start = [], None
            # Сразу сохраняем очищенный батч: если текущее событие окажется дублем
            # из отправленного батча, мы выйдем раньше, и Variable должна быть уже чистой.
            Variable.set(events_variable, "[]")
            Variable.set(batch_start_variable, "")

        event_key = (f"{notification_context['dag_id']}|{notification_context['task_id']}|"
                     f"{notification_context['run_id']}")

        # Дубликат того же события не накапливаем: ни в текущем батче, ни в только
        # что отправленном (повторная доставка события после флаша интервала).
        if any(item.get("key") == event_key for item in events) or event_key in flushed_keys:
            logger.info("[СВОДКА] Событие %s уже в батче %s, дубль пропускаю", event_key, messenger)
            return

        events.append({"key": event_key,
                       "reason": notification_context.get("reason", ""),
                       "dag_id": str(notification_context["dag_id"]),
                       "task_id": str(notification_context["task_id"]),
                       "run_id": str(notification_context["run_id"]),
                       "logical_date": str(notification_context["logical_date"]),
                       "dag_url": str(notification_context["dag_url"]),
                       "task_url": str(notification_context["task_url"]),
                       "mentions": str(notification_context["mentions"])})
        # Защита от разрастания Variable: оставляем последние DIGEST_MAX_EVENTS событий.
        events = events[-self.DIGEST_MAX_EVENTS:]

        if batch_start is None:
            batch_start = now
        Variable.set(events_variable, json.dumps(events, ensure_ascii=False))
        Variable.set(batch_start_variable, batch_start.isoformat())
        logger.info("[СВОДКА] Событие %s добавлено в батч %s (%s шт.), старт батча %s",
                    event_key,
                    messenger,
                    len(events),
                    batch_start.isoformat())

    def _load_digest_batch(self,
                           events_variable: str,
                           batch_start_variable: str) -> tuple[list[dict[str, Any]], Optional[datetime]]:
        """
        Читает батч дайджеста и время его старта из Airflow Variables.

        Некорректный JSON считается пустым батчем (с логом), чтобы мусор
        в Variable не ломал алертинг. Некорректный timestamp старта — батч без старта.
        """
        try:
            raw_events = str(self._variable_get(events_variable, "") or "").strip()
            raw_start = str(self._variable_get(batch_start_variable, "") or "").strip()
        except Exception:
            # отправит точечный алерт.
            raise

        events: list[dict[str, Any]] = []
        if raw_events:
            try:
                loaded = json.loads(raw_events)
                if isinstance(loaded, list):
                    events = [item for item in loaded if isinstance(item, dict)]
            except ValueError:
                LOGGER.warning("[СВОДКА] Variable %s содержит не JSON, начинаю пустой батч", events_variable)

        batch_start: Optional[datetime] = None
        if raw_start:
            try:
                batch_start = datetime.fromisoformat(raw_start)
            except ValueError:
                batch_start = None

        return events, batch_start

    DIGEST_MAX_MESSAGE_CHARS = 3500

    def _send_digest(self, messenger: str, events: list[dict[str, Any]], interval_hours: int, logger) -> None:
        """
        Отправляет накопленный батч сводными сообщениями в основной чат канала.

        Если сообщение превышает лимит канала — батч разбивается на несколько
        сообщений (каждое со своим заголовком). Если отправка упала — исключение
        поднимается, батч НЕ очищается и будет повторён при следующем событии.
        """
        if not events:
            logger.info("[СВОДКА] Батч %s пуст, отправлять нечего", messenger)
            return

        for chunk in self._chunk_digest_events(messenger, events, interval_hours):
            message = self._build_digest_message(messenger, chunk, interval_hours)

            self._send_to_telegram(message=message, logger=logger)

        logger.info("[СВОДКА] Сводка отправлена через %s: %s событий за интервал %s ч",
                    messenger,
                    len(events),
                    interval_hours)

    def _chunk_digest_events(self, messenger, events, interval_hours):
        """
        Разбивает батч на части так, чтобы каждое сообщение влезало в лимит канала.
        """
        if len(events) <= 1:
            return [events]
        if len(self._build_digest_message(messenger, events, interval_hours)) <= self.DIGEST_MAX_MESSAGE_CHARS:
            return [events]
        middle = len(events) // 2
        left = self._chunk_digest_events(messenger, events[:middle], interval_hours)
        right = self._chunk_digest_events(messenger, events[middle:], interval_hours)
        return left + right

    def _format_digest_window(self, events) -> str:
        """
        Окно сводки по фактическим временам событий (logical_date, МСК), а не
        по возрасту батча: одно событие — «08.11 06:00», несколько — диапазон.
        """
        stamps = [str(event.get("logical_date") or "").strip() for event in events]
        stamps = [s for s in stamps if s]
        if not stamps:
            return ""

        def fmt(s):
            if len(s) < 16:
                return s
            return f"{s[8:10]}.{s[5:7]} {s[11:16]}"

        lo, hi = min(stamps), max(stamps)
        if lo == hi:
            return fmt(lo)
        if lo[:10] == hi[:10]:
            return f"{fmt(lo)} – {hi[11:16]}"
        return f"{fmt(lo)} – {fmt(hi)}"

    @staticmethod
    def _digest_event_time(event) -> str:
        """Время события HH:MM из logical_date (уже отформатировано в МСК)."""
        raw_value = str(event.get("logical_date") or "").strip()
        if len(raw_value) >= 16:
            return raw_value[11:16]
        return "-"

    def _build_digest_message(self, messenger, events, interval_hours) -> str:
        """
        Собирает текст дайджеста: заголовок с окном по событиям и по блоку на
        событие в формате Telegram HTML.
        """
        count = len(events)
        window_label = self._format_digest_window(events)

        environment_label = html.escape(self.ENVIRONMENT_LABEL)
        header = f"📊 <b>[{environment_label}] Сводка падений Airflow за {html.escape(window_label)} ({count} шт.)</b>"
        dag_width = max(len(str(event.get("dag_id", "?"))) for event in events)
        task_width = max(len(str(event.get("task_id", "?"))) for event in events)

        body_lines = []
        for event in events:
            time_label = self._digest_event_time(event)
            dag_id = str(event.get("dag_id", "?"))
            task_id = str(event.get("task_id", "?"))
            log_url = str(event.get("task_url") or "")
            owners = str(event.get("mentions") or "").strip()
            line = f"- {time_label:<5} · {dag_id:<{dag_width}} · {task_id:<{task_width}}"
            if log_url:
                line += f" · {log_url}"
            if owners:
                line += f" — {owners}"
            if event.get("reason"):
                line += " · " + str(event["reason"])
            body_lines.append(line)
        escaped_lines = [html.escape(line) for line in body_lines]
        return header + "\n\n<pre>" + "\n".join(escaped_lines) + "</pre>"

    def _normalize_username(self, value: str) -> str:
        """
        Нормализует логин пользователя.

        Parameters
        ----------
        value : str
            Исходное значение логина, которое может содержать пробелы и символ `@`.
        """
        return str(value).strip().lstrip("@").lower()

    def _prepare_usernames(self, values: Iterable[str]) -> list[str]:
        """
        Удаляет пустые логины и дубликаты из списка пользователей.

        Parameters
        ----------
        values : Iterable[str]
            Исходная коллекция логинов, которую нужно привести к чистому виду.
        """
        result: list[str] = []
        seen: set[str] = set()

        for value in values:
            # Нормализуем каждое имя, чтобы одинаково обработать `@user` и `user`.
            normalized = self._normalize_username(value)
            if not normalized:
                continue

            # Дубликаты отсеиваем без учёта регистра.
            lowered = normalized.lower()
            if lowered in seen:
                continue

            seen.add(lowered)
            result.append(normalized)

        return result

    def _split_owner_values(self, value) -> list[str]:
        """
        Разбирает owner из Airflow на отдельные логины.

        Parameters
        ----------
        value : Any
            Значение owner. Может быть строкой вида `user1,user2`, `user1;user2`
            или одиночным значением.
        """
        if not value:
            return []

        if isinstance(value, str):
            normalized = value.replace(";", ",")
            return [item.strip() for item in normalized.split(",") if item.strip()]

        return [str(value).strip()]

    def _get_notification_usernames(self, task, context) -> list[str]:
        """
        Собирает итоговый список логинов для упоминания в уведомлении.

        Parameters
        ----------
        task : Any
            Task instance Airflow, из которого можно взять owner.
        context : dict
            Контекст Airflow. Используется как дополнительный источник owner.
        """
        usernames: list[str] = []

        if self.USE_AIRFLOW_OWNER:
            # В разных версиях Airflow owner может лежать в разных объектах.
            owner_sources = [getattr(task, "owner", None),
                             getattr(getattr(task, "task", None), "owner", None),
                             getattr(context.get("task"), "owner", None) if context else None]

            for owner_value in owner_sources:
                owner_usernames = self._split_owner_values(owner_value)
                if owner_usernames:
                    usernames.extend(owner_usernames)
                    break

        # Дополнительные логины всегда добавляем после owner, чтобы сохранить понятный порядок.
        usernames.extend(self.additional_usernames)
        prepared = self._prepare_usernames(usernames)

        # Фильтруем служебные значения вроде `airflow`, чтобы они не попадали в текст.
        ignored_values = {item.lower() for item in self.IGNORED_OWNER_VALUES}
        return [username for username in prepared if username.lower() not in ignored_values]

    def _build_notification_context(self, task, context) -> dict[str, Any]:
        """
        Собирает общий контекст уведомления, который одинаково нужен всем каналам.

        Parameters
        ----------
        task : Any
            Task instance Airflow с `dag_id`, `task_id`, `owner` и `log_url`.
        context : dict
            Контекст Airflow с `run_id`, датами выполнения и дополнительными объектами.
        """
        notification_usernames = self._get_notification_usernames(task, context)
        run_id = str(getattr(task, "run_id", None) or context.get("run_id") or "")

        return {"dag_id": task.dag_id,
                "task_id": task.task_id,
                "run_id": run_id,
                "logical_date": self._get_logical_date(task, context),
                "dag_url": self._build_dag_url(task.dag_id),
                "task_url": self._build_task_url(task, context),
                "mentions": " ".join(f"@{username}" for username in notification_usernames)}

    def _get_variable_value(self, variable_name: str, *, required: bool, description: str) -> str:
        """
        Читает значение из Airflow Variable и при необходимости проверяет, что оно не пустое.

        Parameters
        ----------
        variable_name : str
            Имя Airflow Variable, которое нужно прочитать.
        required : bool
            Нужно ли считать пустое значение ошибкой.
        description : str
            Человекочитаемое описание значения для понятной ошибки в логах.
        """
        value = self._variable_get(variable_name, "")
        if not value and variable_name in (self.TELEGRAM_BOT_TOKEN_VARIABLE, self.TELEGRAM_CHAT_ID_VARIABLE):
            value = os.environ.get(variable_name.upper(), "")
        prepared = str(value).strip()

        if required and not prepared:
            raise ValueError(f"{description} пустой. Создайте Airflow Variable {variable_name!r}.")

        return prepared

    def _get_airflow_webserver_url(self) -> str:
        """
        Возвращает базовый URL Airflow для построения ссылок в уведомлении.
        """
        # Убираем хвостовой slash, чтобы ссылки ниже собирались без двойных `/`.
        return self._get_variable_value(self.AIRFLOW_URL_VARIABLE,
                                        required=False,
                                        description="URL Airflow").rstrip("/") or "http://127.0.0.1:18080"

    def _get_telegram_credentials(self) -> tuple[str, str, Optional[int]]:
        """
        Читает из Airflow Variables креды для Telegram.

        `message_thread_id` остаётся опциональным: если Variable пустая, сообщение
        уйдёт в основной чат без привязки к топику.
        """
        bot_token = self._get_variable_value(self.TELEGRAM_BOT_TOKEN_VARIABLE,
                                             required=True,
                                             description="Токен Telegram-бота")
        chat_id = self._get_variable_value(self.TELEGRAM_CHAT_ID_VARIABLE,
                                           required=True,
                                           description="Идентификатор Telegram-чата")
        raw_topic_id = self._get_variable_value(self.TELEGRAM_TOPIC_ID_VARIABLE,
                                                required=False,
                                                description="Идентификатор Telegram topic")

        if not raw_topic_id:
            return bot_token, chat_id, None

        try:
            topic_id = int(raw_topic_id)
        except (TypeError, ValueError) as exc:
            raise ValueError("Идентификатор Telegram topic должен быть целым числом, "
                             f"сейчас: {raw_topic_id!r}") from exc

        return bot_token, chat_id, topic_id

    def _build_dag_url(self, dag_id: str) -> str:
        """
        Строит ссылку на DAG в Airflow UI.

        Parameters
        ----------
        dag_id : str
            Идентификатор DAG, который нужно открыть в веб-интерфейсе Airflow.
        """

        airflow_webserver_url = self._get_airflow_webserver_url()
        if not airflow_webserver_url:
            return ""

        return f"{airflow_webserver_url}/dags/{dag_id}"

    def _build_task_url(self, task, context) -> str:
        """
        Строит внешнюю ссылку на логи задачи.

        Airflow сам формирует корректный путь и query-параметры через task.log_url,
        но hostname заменяется на значение webserver_url_callback.
        """
        airflow_webserver_url = self._get_airflow_webserver_url()
        task_log_url = str(getattr(task, "log_url", "") or "").strip()

        if task_log_url.startswith(("http://", "https://")):
            # Если внешний URL не настроен, возвращаем ссылку Airflow как есть.
            if not airflow_webserver_url:
                return task_log_url

            original = urlsplit(task_log_url)
            external = urlsplit(airflow_webserver_url)

            if not external.scheme or not external.netloc:
                raise ValueError(f"Airflow Variable {self.AIRFLOW_URL_VARIABLE!r} должна содержать полный URL, "
                                 "например https://airflow.ru. "
                                 f"Сейчас указано: {airflow_webserver_url!r}")

            # Поддержка случая, когда Airflow опубликован с префиксом,
            # например https://example.com/airflow.
            external_prefix = external.path.rstrip("/")
            original_path = original.path

            if external_prefix and not original_path.startswith(external_prefix + "/"):
                original_path = f"{external_prefix}/{original_path.lstrip('/')}"

            return urlunsplit((external.scheme, external.netloc, original_path, original.query, original.fragment))

        if not airflow_webserver_url:
            return ""

        # Fallback на случай, если task.log_url отсутствует.
        run_id = quote(str(getattr(task, "run_id", None) or context.get("run_id") or ""), safe="")
        dag_id = quote(str(task.dag_id), safe="")
        task_id = quote(str(task.task_id), safe="")

        return f"{airflow_webserver_url}/dags/{dag_id}/runs/{run_id}/tasks/{task_id}"

    def _format_datetime(self, value) -> str:
        """Приводит дату Airflow к московскому времени."""
        if value is None:
            return ""

        try:
            parsed = (pendulum.instance(value) if isinstance(value, datetime)
                      else pendulum.parse(str(value).strip().replace("Z", "+00:00")))
            return parsed.in_timezone("Europe/Moscow").format("YYYY-MM-DD HH:mm:ss")
        except (TypeError, ValueError):
            return str(value).replace("T", " ").replace("+00:00", "").replace("Z", "")

    def _get_logical_date(self, task, context) -> str:
        """
        Достаёт дату выполнения задачи из доступных полей Airflow.

        Parameters
        ----------
        task : Any
            Task instance Airflow. Нужен как fallback-источник `start_date`.
        context : dict
            Контекст Airflow, в котором могут лежать `logical_date`, `execution_date` и `dag_run`.
        """
        dag_run = context.get("dag_run")
        dt = (context.get("logical_date")
              or context.get("execution_date")
              or getattr(dag_run, "logical_date", None)
              or getattr(dag_run, "execution_date", None)
              or getattr(task, "start_date", None))
        return self._format_datetime(dt)

    def _format_timespan(self, seconds: float) -> str:
        """
        Преобразует секунды в короткий читаемый формат для логов anti-spam.

        Parameters
        ----------
        seconds : float
            Количество секунд между двумя отправками уведомления.
        """
        seconds = int(seconds)

        if seconds < 60:
            return f"{seconds} сек"

        minutes, sec = divmod(seconds, 60)
        if minutes < 60:
            return f"{minutes} мин {sec} сек"

        hours, minutes = divmod(minutes, 60)
        return f"{hours} ч {minutes} мин {sec} сек"

    VARIABLE_KEY_MAX_LENGTH = 200

    @staticmethod
    def _variable_key(prefix: str, *parts) -> str:
        """
        Собирает ключ Variable; слишком длинный ключ (dag_id/task_id/run_id бывают
        длинными в Airflow 3.x) хешируется, чтобы не упереться в лимит 250 символов.
        """
        key = prefix + "_".join(str(part) for part in parts)
        if len(key) <= MessengerFailureCallback.VARIABLE_KEY_MAX_LENGTH:
            return key
        return prefix + hashlib.sha256(key.encode("utf-8")).hexdigest()[:40]

    def _can_send_error_notification(self,
                                     messenger: str,
                                     dag_id: str,
                                     task_id: str,
                                     run_id: str,
                                     logger: Optional[logging.Logger] = None) -> tuple:
        """
        Проверяет anti-spam для конкретного канала и считает повторные падения.
        НИЧЕГО не записывает: значения для фиксации возвращаются, а запись делает
        _commit_antispam только после успешной отправки — иначе HTTP-ошибка
        «съедала» бы повторную доставку на окно THROTTLE_SECONDS.

        Дедупликация по ключу `(dag_id, task_id, run_id)`: повторная
        доставка одного и того же события в окне THROTTLE_SECONDS не шлётся,
        а падения одной задачи в РАЗНЫХ запусках алертятся (каждое — отдельное
        событие). Серия падений в разных запусках учитывается отдельным streak-ключом
        без run_id: если задача продолжает падать в близком окне, сообщение получает
        пометку «Ошибка продолжается».

        Возвращает: (can_send, repetition_count, timestamp_key, streak_key,
        timestamp_iso, streak_value). При can_send=False — остальные поля пустые.

        Parameters
        ----------
        messenger : str
            Имя канала, для которого проверяется anti-spam: `telegram`.
        dag_id : str
            Идентификатор DAG.
        task_id : str
            Идентификатор task.
        run_id : str
            Идентификатор запуска DAG — часть ключа дедупликации.
        logger : Optional[logging.Logger]
            Логгер, в который пишем служебную информацию по anti-spam.
        """
        if logger is None:
            logger = LOGGER

        if self.THROTTLE_SECONDS <= 0:
            # Нулевое или отрицательное значение означает, что anti-spam явно выключен.
            return True, 1, "", "", "", ""

        # run_id в ключе: дубликат одного события не пройдёт, другой запуск — пройдёт.
        timestamp_key = self._variable_key("alert_last_error_", messenger, dag_id, task_id, run_id)
        streak_key = self._variable_key("alert_error_streak_", messenger, dag_id, task_id)
        now = self._utc_now()

        # 1. Дедуп одного события (тот же dag_id/task_id/run_id) в окне THROTTLE_SECONDS.
        try:
            last_timestamp = self._variable_get(timestamp_key, None)
        except Exception:
            logger.exception("[THROTTLE] Variable %s недоступна, считаю, что истории нет", timestamp_key)
            last_timestamp = None
        if last_timestamp:
            try:
                previous_dt = datetime.fromisoformat(str(last_timestamp))
                if previous_dt.tzinfo is None:
                    previous_dt = previous_dt.replace(tzinfo=timezone.utc)
                elapsed = (now - previous_dt).total_seconds()

                if elapsed < self.THROTTLE_SECONDS:
                    logger.info("[THROTTLE] Пропускаю %s для %s.%s (run_id=%s), " "последнее уведомление было %s назад",
                                messenger,
                                dag_id,
                                task_id,
                                run_id,
                                self._format_timespan(elapsed))
                    return False, 0, "", "", "", ""
            except Exception:
                logger.exception("[THROTTLE] Не удалось распарсить timestamp из %s", timestamp_key)

        # 2. Серия падений задачи в разных запусках (streak без run_id).
        # Формат значения: `count|iso_timestamp`; старый формат `count` поддерживается,
        # но без времени серию продолжить нельзя — начинаем новую.
        repetition_count, streak_timestamp = self._read_streak(streak_key)
        if streak_timestamp is None:
            repetition_count = 1
        elif (now - streak_timestamp).total_seconds() < 2 * self.THROTTLE_SECONDS:
            repetition_count += 1
        else:
            repetition_count = 1

        return (True,
                repetition_count,
                timestamp_key,
                streak_key,
                now.isoformat(),
                f"{repetition_count}|{now.isoformat()}")

    def _commit_antispam(self,
                         timestamp_key: str,
                         streak_key: str,
                         timestamp_iso: str,
                         streak_value: str,
                         logger) -> None:
        """
        Фиксирует anti-spam ПОСЛЕ успешной отправки сообщения.

        Ошибка записи не роняет алерт (сообщение уже ушло) — только логируется.
        """
        try:
            Variable.set(timestamp_key, timestamp_iso)
            Variable.set(streak_key, streak_value)
        except Exception:
            logger.exception("[THROTTLE] Не удалось зафиксировать anti-spam (%s)", timestamp_key)

    @staticmethod
    def _read_streak(streak_key: str) -> tuple[int, Optional[datetime]]:
        """
        Читает streak из Variable: возвращает `(количество, время последнего события)`.

        Новый формат `count|iso_timestamp`, старый формат (просто число) — без времени.
        Некорректное значение трактуется как начало новой серии `(1, None)`.
        """
        try:
            raw_value = str(MessengerFailureCallback._variable_get(streak_key, "") or "").strip()
        except Exception:
            return 1, None
        if not raw_value:
            return 1, None

        if "|" in raw_value:
            raw_count, _, raw_timestamp = raw_value.partition("|")
            timestamp: Optional[datetime] = None
            if raw_timestamp.strip():
                try:
                    timestamp = datetime.fromisoformat(raw_timestamp.strip())
                except ValueError:
                    timestamp = None
            try:
                return max(int(raw_count.strip() or "1"), 1), timestamp
            except (TypeError, ValueError):
                return 1, timestamp

        try:
            return max(int(raw_value), 1), None
        except (TypeError, ValueError):
            return 1, None

    def _send_via_messenger(self, messenger: str, notification_context: dict[str, Any], logger):
        """
        Выполняет полный цикл отправки через один конкретный канал.

        Parameters
        ----------
        messenger : str
            Имя канала отправки: `telegram`.
        notification_context : dict[str, Any]
            Уже собранные общие данные по падению задачи.
        logger : logging.Logger
            Логгер task instance или fallback-логгер модуля.
        """
        dag_id = str(notification_context["dag_id"])
        task_id = str(notification_context["task_id"])
        run_id = str(notification_context["run_id"])

        (can_send,
         repetition_count,
         timestamp_key,
         streak_key,
         timestamp_iso,
         streak_value) = self._can_send_error_notification(messenger=messenger,
                                                           dag_id=dag_id,
                                                           task_id=task_id,
                                                           run_id=run_id,
                                                           logger=logger)
        if not can_send:
            return False

        message = self._build_telegram_message(notification_context, repetition_count)
        receipt = self._send_to_telegram(message=message, logger=logger)
        logger.info("Уведомление в Telegram отправлено для %s.%s", dag_id, task_id)

        # Фиксируем anti-spam только после успешной отправки: при HTTP-ошибке
        # следующая попытка не будет подавлена.
        if timestamp_key:
            self._commit_antispam(timestamp_key, streak_key, timestamp_iso, streak_value, logger)
        return receipt

    def _build_telegram_message(self, notification_context: dict[str, Any], repetition_count: int) -> str:
        """
        Собирает текст сообщения для Telegram в HTML-разметке.

        Parameters
        ----------
        notification_context : dict[str, Any]
            Общие данные по ошибке: dag_id, task_id, ссылки, время и упоминания.
        repetition_count : int
            Количество повторных падений подряд для текущего канала.
        """
        dag_id = html.escape(str(notification_context["dag_id"]))
        dag_url = html.escape(str(notification_context["dag_url"]), quote=True)
        task_id = html.escape(str(notification_context["task_id"]))
        logical_date = html.escape(str(notification_context["logical_date"]))
        task_url = html.escape(str(notification_context["task_url"]), quote=True)
        mentions = html.escape(str(notification_context["mentions"]))

        dag_link = f'<a href="{dag_url}">{dag_id}</a>' if dag_url else dag_id
        task_link = f'<a href="{task_url}">{task_id}</a>' if task_url else task_id
        lines = [f"🚨 <b>[{html.escape(self.ENVIRONMENT_LABEL)}] Ошибка в Airflow DAG!</b>",
                 "",
                 f"<b>DAG:</b> {dag_link}",
                 f"<b>Task:</b> {task_link}"]
        if logical_date:
            lines.append(f"<b>Время запуска:</b> {logical_date} МСК")
        reason = notification_context.get("reason")
        if reason:
            lines.extend(["", "<b>Ошибка</b>", f"<pre>{html.escape(reason)}</pre>"])
        if repetition_count > 1:
            lines.append(f"Сбоев подряд · {repetition_count}")
        if mentions:
            lines.append(f"Ответственные · {mentions}")
        if task_url:
            lines.extend(["", f'<a href="{task_url}">Открыть лог задачи →</a>'])

        return "\n".join(lines).strip()

    def _send_to_telegram(self, message: str, logger=None, reply_to=None) -> tuple[str, int]:
        """
        Отправляет сообщение в Telegram через метод `sendMessage`.

        Parameters
        ----------
        message : str
            Уже собранный HTML-текст уведомления для Telegram.
        logger : Optional[logging.Logger]
            Логгер для записи ответа API и ошибок отправки.
        """
        if logger is None:
            logger = LOGGER

        bot_token, chat_id, topic_id = self._get_telegram_credentials()
        url = f"{self.TELEGRAM_API_BASE_URL}/bot{bot_token}/sendMessage"
        payload = {"chat_id": chat_id, "text": message, "parse_mode": "HTML", "disable_web_page_preview": True}
        if reply_to:
            payload["chat_id"], original_id = reply_to
            payload["reply_parameters"] = {"message_id": original_id, "allow_sending_without_reply": False}

        # topic_id добавляем только если он действительно задан для forum/supergroup.
        if topic_id is not None:
            payload["message_thread_id"] = topic_id

        try:
            proxy_url = os.getenv("TELEGRAM_PROXY_URL")
            proxies = {"https": proxy_url} if proxy_url else None
            response = requests.post(url, json=payload, timeout=self.REQUEST_TIMEOUT, proxies=proxies)
            accepted = response.ok and response.json().get("ok") is True
        except (requests.RequestException, ValueError):
            raise RuntimeError("Telegram delivery failed") from None
        if not accepted:
            raise RuntimeError(f"Telegram rejected notification (HTTP {response.status_code})")
        logger.info("Telegram notification delivered")
        sent = response.json()["result"]
        return str(sent["chat"]["id"]), sent["message_id"]
