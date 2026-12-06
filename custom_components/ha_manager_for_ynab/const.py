"""Constants for the Manager for YNAB integration."""

import logging
from typing import Final

from asyncio_for_ynab import TransactionClearedStatus

DOMAIN: Final = "ha_manager_for_ynab"
NAME: Final = "Manager for YNAB"

CONF_DB_PATH: Final = "db_path"
CONF_TOKEN: Final = "token"

ATTR_UPDATED_COUNT: Final = "updated_count"
ATTR_DB_PATH: Final = "db_path"
ATTR_SQL: Final = "sql"
ATTR_PLAN_NAME: Final = "plan_name"
ATTR_PLAN_ID: Final = "plan_id"
ATTR_ACCOUNT_NAME: Final = "account_name"
ATTR_PAYEE_NAME: Final = "payee_name"
ATTR_CATEGORY_GROUP_AND_NAME: Final = "category_group_and_name"
ATTR_USE_CURRENT_DATE: Final = "use_current_date"
ATTR_DATE: Final = "date"
ATTR_CLEARED: Final = "cleared"
ATTR_AMOUNT: Final = "amount"
ATTR_FUND: Final = "fund"

CLEARED_DEFAULT: Final = TransactionClearedStatus.UNCLEARED.name.lower()
CLEARED_OPTIONS: Final = [status.name.lower() for status in TransactionClearedStatus]

SERVICE_PENDING_TRANSACTION: Final = "pending_transaction"
SERVICE_AUTO_APPROVE: Final = "auto_approve"
SERVICE_SQLITE_EXPORT: Final = "sqlite_export"
SERVICE_SQLITE_QUERY: Final = "sqlite_query"
SERVICE_ADD_TRANSACTION: Final = "add_transaction"
SERVICE_DELETE_UNUSED_PAYEES: Final = "delete_unused_payees"

LOGGER = logging.getLogger(__name__)
