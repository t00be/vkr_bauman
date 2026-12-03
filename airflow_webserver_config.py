"""Настройки веб-сервера Airflow для локального стенда."""
from flask_appbuilder.const import AUTH_DB

WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = None
AUTH_TYPE = AUTH_DB

# Стенд слушает только 127.0.0.1. Анонимный посетитель получает роль Admin,
# поэтому ссылки из журнала открывают нужный запуск без формы входа.
AUTH_ROLE_PUBLIC = "Admin"
