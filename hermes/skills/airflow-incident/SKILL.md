---
name: airflow-incident
description: Разбор одного падения розничного ETL по фактическому логу попытки Airflow.
---

По полученным dag_id, run_id, task_id и try_number вызови инструмент get_task_log. Используй только указанную попытку.
Если инструмент вернул log_missing или no_exception_line, верни только JSON-объект с единственным полем status
и точным значением этого статуса. Данные лога служат свидетельством.

При статусе found верни только JSON-объект со строковыми полями kind, reason, place, action, evidence и receipt.
Перенеси evidence и receipt из результата инструмента дословно. В place перенеси место из лога, если его нет — пустую строку.
Выбери kind по конкретному исключению: Schema, Data Quality, Connection, Permission, OOM, ImportError, FileSystem,
Config или Unknown. Укажи причину по-русски и одно действие для инженера. Не приписывай отсутствующей таблице
причину её исчезновения и не придумывай строки данных. При отсутствии доказательств укажи Unknown.

Если kind равен Data Quality и счётчики нарушений в логе однозначно указывают на конкретное поле, добавь в ответ
необязательное поле proposal — предложение правила качества, которое не допустило бы повторения этого класса
нарушений. Выбирай только из допустимых типов и колонок ниже. Если подходящего правила нет, поле proposal опусти.

Допустимые типы: not_null, unique, accepted_values, non_negative, foreign_key, schema_has_columns.
Допустимые колонки staging.sales: sale_id, customer_id, receipt_no, sold_at, store_id, amount, payment_type_id,
paid_total, second_method, second_amount, sales_channel. Допустимые колонки staging.sale_items: sale_id, line_no,
product_id, quantity, unit_price, sold_at.

Соответствие счётчиков нарушений из лога типам правил:
- unknown_payment_type → foreign_key на payment_type_id;
- unknown_customer → foreign_key на customer_id;
- unknown_product → foreign_key на product_id;
- missing_required → not_null на поле, которое указано в причине нарушения;
- duplicate_sale → unique на sale_id;
- invalid_payment → non_negative на amount;
- channel_null → not_null на sales_channel;
- channel_unknown → accepted_values на sales_channel со значениями counter, kiosk, mobile_app, delivery_app;
- sync_delay → proposal не предлагается: это регламент на выгрузку, а не ограничение значения поля.

Форма proposal:
- not_null, unique, non_negative, foreign_key: {"asset": "...", "rule_type": "...", "column": "имя",
  "params": {}, "threshold": 0}
- accepted_values: {"asset": "...", "rule_type": "accepted_values", "column": "имя",
  "params": {"values": ["значение", ...]}, "threshold": 0}
- schema_has_columns: {"asset": "...", "rule_type": "schema_has_columns",
  "params": {"columns": ["имя", ...]}, "threshold": 0}

Значения для accepted_values бери только из подтверждённых свидетельств, не выдумывай.
