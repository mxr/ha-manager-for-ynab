"""The Manager for YNAB integration."""

import copy
import datetime
import functools
import sqlite3
from dataclasses import dataclass
from dataclasses import field
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

import probatio
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant
from homeassistant.core import ServiceCall
from homeassistant.core import ServiceResponse
from homeassistant.core import SupportsResponse
from homeassistant.core import callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import service as service_helper
from homeassistant.util import dt as dt_util
from homeassistant.util.yaml import load_yaml_dict

from . import _api
from .const import ATTR_ACCOUNT_NAME
from .const import ATTR_AMOUNT
from .const import ATTR_CATEGORY_GROUP_AND_NAME
from .const import ATTR_CLEARED
from .const import ATTR_DATE
from .const import ATTR_FUND
from .const import ATTR_PAYEE_NAME
from .const import ATTR_PLAN_ID
from .const import ATTR_PLAN_NAME
from .const import ATTR_SQL
from .const import ATTR_USE_CURRENT_DATE
from .const import CLEARED_DEFAULT
from .const import CLEARED_OPTIONS
from .const import CONF_DB_PATH
from .const import CONF_TOKEN
from .const import DOMAIN
from .const import LOGGER
from .const import SERVICE_ADD_TRANSACTION
from .const import SERVICE_AUTO_APPROVE
from .const import SERVICE_DELETE_UNUSED_PAYEES
from .const import SERVICE_PENDING_TRANSACTION
from .const import SERVICE_SQLITE_EXPORT
from .const import SERVICE_SQLITE_QUERY

if TYPE_CHECKING:
    from collections.abc import Callable

    from homeassistant.config_entries import ConfigEntry
    from homeassistant.helpers.typing import ConfigType
    from manager_for_ynab.auto_approve import AutoApproveResult

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)
PLATFORMS: list[Platform] = [Platform.SENSOR]
SERVICES_YAML_PATH = Path(__file__).parent / "services.yaml"


@functools.lru_cache
def _add_transaction_service_description() -> dict[str, Any]:
    """Return the static add_transaction service description from services.yaml.

    Cached (no arguments, so this is a single cached value) because the
    caller is a @callback that runs on the event loop and fires on every
    setup, sqlite_export, and add_transaction call; without caching it would
    do a blocking file read and YAML parse on the loop every time instead of
    once per process.
    """
    services = load_yaml_dict(SERVICES_YAML_PATH)
    return services[SERVICE_ADD_TRANSACTION]


def _current_local_date() -> datetime.date:
    """Return the current date in Home Assistant's local timezone."""
    return dt_util.now().date()


PENDING_TRANSACTION_SCHEMA = probatio.Schema(
    {
        probatio.Required("for_real", default=False): cv.boolean,
        probatio.Required("sync", default=True): cv.boolean,
        probatio.Required("quiet", default=False): cv.boolean,
    }
)
AUTO_APPROVE_SCHEMA = probatio.Schema(
    {
        probatio.Required("for_real", default=False): cv.boolean,
        probatio.Required("sync", default=True): cv.boolean,
        probatio.Required("quiet", default=False): cv.boolean,
    }
)
DELETE_UNUSED_PAYEES_SCHEMA = probatio.Schema(
    {
        probatio.Optional(ATTR_PLAN_ID): cv.string,
        probatio.Required("for_real", default=False): cv.boolean,
        probatio.Required("sync", default=True): cv.boolean,
        probatio.Required("quiet", default=False): cv.boolean,
    }
)
SQLITE_EXPORT_SCHEMA = probatio.Schema(
    {
        probatio.Required("full_refresh", default=False): cv.boolean,
        probatio.Required("quiet", default=False): cv.boolean,
    }
)
SQLITE_QUERY_SCHEMA = probatio.Schema(
    {
        probatio.Required("sync", default=True): cv.boolean,
        probatio.Required(ATTR_SQL): cv.string,
    }
)
ADD_TRANSACTION_SCHEMA = probatio.Schema(
    {
        probatio.Optional(ATTR_PLAN_NAME): cv.string,
        probatio.Required(ATTR_ACCOUNT_NAME): probatio.All(
            cv.ensure_list, [cv.string], probatio.Length(min=1)
        ),
        probatio.Required(ATTR_PAYEE_NAME): cv.string,
        probatio.Optional(ATTR_CATEGORY_GROUP_AND_NAME): cv.string,
        probatio.Required(ATTR_USE_CURRENT_DATE, default=True): cv.boolean,
        probatio.Required(
            ATTR_DATE, default=lambda: _current_local_date().isoformat()
        ): probatio.Coerce(datetime.date.fromisoformat),
        probatio.Required(ATTR_CLEARED, default=CLEARED_DEFAULT): probatio.In(
            CLEARED_OPTIONS
        ),
        probatio.Required(ATTR_AMOUNT): probatio.Coerce(
            lambda value: Decimal(str(value))
        ),
        probatio.Required(ATTR_FUND, default=True): cv.boolean,
        probatio.Required("sync", default=True): cv.boolean,
        probatio.Required("quiet", default=False): cv.boolean,
    }
)


@dataclass
class RuntimeData:
    """Mutable runtime state for the config entry."""

    token: str
    db_path: str
    pending_transaction_updated_count: int | None = None
    auto_approve_approved_count: int | None = None
    auto_approve_cleared_count: int | None = None
    _listeners: list[Callable[[], None]] = field(default_factory=list)

    @callback
    def async_add_listener(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Register a listener for in-memory state changes."""
        self._listeners.append(listener)

        @callback
        def unsubscribe() -> None:
            if listener in self._listeners:
                self._listeners.remove(listener)

        return unsubscribe

    @callback
    def async_set_pending_transaction_updated_count(self, updated_count: int) -> None:
        """Store the last successful pending transaction count."""
        self.pending_transaction_updated_count = updated_count
        for listener in list(self._listeners):
            listener()

    @callback
    def async_set_auto_approve_counts(self, result: AutoApproveResult) -> None:
        """Store the last successful auto approve counts."""
        self.auto_approve_approved_count = result.updated_count
        self.auto_approve_cleared_count = result.cleared
        for listener in list(self._listeners):
            listener()

    @callback
    def async_set_auto_approve_approved_count(self, approved_count: int) -> None:
        """Store the last successful auto approve approved count."""
        self.auto_approve_approved_count = approved_count
        for listener in list(self._listeners):
            listener()

    @callback
    def async_set_auto_approve_cleared_count(self, cleared_count: int) -> None:
        """Store the last successful auto approve cleared count."""
        self.auto_approve_cleared_count = cleared_count
        for listener in list(self._listeners):
            listener()


type ManagerForYnabConfigEntry = ConfigEntry[RuntimeData]


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up the Manager for YNAB integration."""
    hass.data.setdefault(DOMAIN, {})
    # Warm the lru_cache off the event loop so later @callback paths (which
    # run on the loop) hit the cache instead of doing a blocking file read.
    await hass.async_add_executor_job(_add_transaction_service_description)
    await _async_register_services(hass)
    return True


async def async_setup_entry(
    hass: HomeAssistant, entry: ManagerForYnabConfigEntry
) -> bool:
    """Set up Manager for YNAB from a config entry."""
    entry.runtime_data = RuntimeData(
        token=entry.data[CONF_TOKEN], db_path=entry.data[CONF_DB_PATH]
    )
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = entry.runtime_data
    await _update_add_transaction_service_schema(hass, entry.runtime_data)
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    return True


async def async_unload_entry(
    hass: HomeAssistant, entry: ManagerForYnabConfigEntry
) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id, None)
    return unload_ok


async def _async_register_services(hass: HomeAssistant) -> None:
    """Register integration services."""

    async def async_handle_pending_transaction(call: ServiceCall) -> None:
        runtime_data = _get_runtime_data(hass)
        try:
            result = await _api.run_pending_transaction(
                runtime_data.token,
                Path(runtime_data.db_path),
                for_real=call.data["for_real"],
                sync=call.data["sync"],
                quiet=call.data["quiet"],
            )
        except Exception as err:
            LOGGER.exception("pending_transaction failed")
            raise HomeAssistantError(f"pending_transaction failed: {err}") from err

        runtime_data.async_set_pending_transaction_updated_count(result.updated_count)
        if call.data["sync"]:
            _schedule_update_add_transaction_service_schema(hass, runtime_data)

    async def async_handle_auto_approve(call: ServiceCall) -> None:
        runtime_data = _get_runtime_data(hass)
        try:
            result = await _api.run_auto_approve(
                runtime_data.token,
                Path(runtime_data.db_path),
                for_real=call.data["for_real"],
                sync=call.data["sync"],
                quiet=call.data["quiet"],
            )
        except Exception as err:
            LOGGER.exception("auto_approve failed")
            raise HomeAssistantError(f"auto_approve failed: {err}") from err

        runtime_data.async_set_auto_approve_counts(result)
        if call.data["sync"]:
            _schedule_update_add_transaction_service_schema(hass, runtime_data)

    async def async_handle_delete_unused_payees(call: ServiceCall) -> ServiceResponse:
        runtime_data = _get_runtime_data(hass)
        try:
            result = await _api.run_delete_unused_payees(
                runtime_data.token,
                Path(runtime_data.db_path),
                plan_id=call.data.get(ATTR_PLAN_ID) or None,
                for_real=call.data["for_real"],
                sync=call.data["sync"],
                quiet=call.data["quiet"],
            )
        except Exception as err:
            LOGGER.exception("delete_unused_payees failed")
            raise HomeAssistantError(f"delete_unused_payees failed: {err}") from err

        if call.data["sync"]:
            _schedule_update_add_transaction_service_schema(hass, runtime_data)
        return cast("ServiceResponse", result)

    async def async_handle_sqlite_export(call: ServiceCall) -> None:
        runtime_data = _get_runtime_data(hass)
        try:
            await _api.run_sqlite_export(
                runtime_data.token,
                Path(runtime_data.db_path),
                full_refresh=call.data["full_refresh"],
                quiet=call.data["quiet"],
            )
            _schedule_update_add_transaction_service_schema(hass, runtime_data)
        except Exception as err:
            LOGGER.exception("sqlite_export failed")
            raise HomeAssistantError(f"sqlite_export failed: {err}") from err

    async def async_handle_sqlite_query(call: ServiceCall) -> ServiceResponse:
        runtime_data = _get_runtime_data(hass)
        try:
            if call.data["sync"]:
                await _api.run_sqlite_export(
                    runtime_data.token,
                    Path(runtime_data.db_path),
                    full_refresh=False,
                    quiet=True,
                )
                _schedule_update_add_transaction_service_schema(hass, runtime_data)
            result = await _api.run_sql_query(
                Path(runtime_data.db_path),
                call.data[ATTR_SQL],
            )
        except Exception as err:
            LOGGER.exception("sqlite_query failed")
            raise HomeAssistantError(f"sqlite_query failed: {err}") from err

        return cast("ServiceResponse", result)

    async def async_handle_add_transaction(call: ServiceCall) -> None:
        runtime_data = _get_runtime_data(hass)
        try:
            await _api.run_add_transaction(
                runtime_data.token,
                Path(runtime_data.db_path),
                plan_name=call.data.get(ATTR_PLAN_NAME) or None,
                account_names=call.data[ATTR_ACCOUNT_NAME],
                payee_name=call.data[ATTR_PAYEE_NAME],
                category_group_and_name=call.data.get(ATTR_CATEGORY_GROUP_AND_NAME)
                or None,
                date=_current_local_date()
                if call.data.get(ATTR_USE_CURRENT_DATE, True)
                else call.data[ATTR_DATE],
                cleared=call.data[ATTR_CLEARED],
                amount=call.data[ATTR_AMOUNT],
                fund=call.data[ATTR_FUND],
                sync=call.data["sync"],
                quiet=call.data["quiet"],
            )
            if call.data["sync"]:
                _schedule_update_add_transaction_service_schema(hass, runtime_data)
        except Exception as err:
            LOGGER.exception("add_transaction failed")
            raise HomeAssistantError(f"add_transaction failed: {err}") from err

    if not hass.services.has_service(DOMAIN, SERVICE_PENDING_TRANSACTION):
        hass.services.async_register(
            DOMAIN,
            SERVICE_PENDING_TRANSACTION,
            async_handle_pending_transaction,
            schema=PENDING_TRANSACTION_SCHEMA,
        )

    if not hass.services.has_service(DOMAIN, SERVICE_AUTO_APPROVE):
        hass.services.async_register(
            DOMAIN,
            SERVICE_AUTO_APPROVE,
            async_handle_auto_approve,
            schema=AUTO_APPROVE_SCHEMA,
        )

    if not hass.services.has_service(DOMAIN, SERVICE_DELETE_UNUSED_PAYEES):
        hass.services.async_register(
            DOMAIN,
            SERVICE_DELETE_UNUSED_PAYEES,
            async_handle_delete_unused_payees,
            schema=DELETE_UNUSED_PAYEES_SCHEMA,
            supports_response=SupportsResponse.OPTIONAL,
        )

    if not hass.services.has_service(DOMAIN, SERVICE_SQLITE_EXPORT):
        hass.services.async_register(
            DOMAIN,
            SERVICE_SQLITE_EXPORT,
            async_handle_sqlite_export,
            schema=SQLITE_EXPORT_SCHEMA,
        )

    if not hass.services.has_service(DOMAIN, SERVICE_SQLITE_QUERY):
        hass.services.async_register(
            DOMAIN,
            SERVICE_SQLITE_QUERY,
            async_handle_sqlite_query,
            schema=SQLITE_QUERY_SCHEMA,
            supports_response=SupportsResponse.ONLY,
        )

    if not hass.services.has_service(DOMAIN, SERVICE_ADD_TRANSACTION):
        hass.services.async_register(
            DOMAIN,
            SERVICE_ADD_TRANSACTION,
            async_handle_add_transaction,
            schema=ADD_TRANSACTION_SCHEMA,
        )


@callback
def _schedule_update_add_transaction_service_schema(
    hass: HomeAssistant, runtime_data: RuntimeData
) -> None:
    hass.async_create_task(
        _update_add_transaction_service_schema(hass, runtime_data),
        "ha_manager_for_ynab update add_transaction schema",
    )


async def _update_add_transaction_service_schema(
    hass: HomeAssistant, runtime_data: RuntimeData
) -> None:
    """Update add-transaction service dropdowns from the current SQLite export."""
    try:
        options = await _api.get_add_transaction_options(Path(runtime_data.db_path))
    except sqlite3.Error, OSError:
        LOGGER.debug("Could not load add_transaction service choices", exc_info=True)
        return

    _set_add_transaction_service_schema(hass, options)


@callback
def _set_add_transaction_service_schema(
    hass: HomeAssistant, options: dict[str, object]
) -> None:
    """Set dynamic service metadata for add_transaction.

    Only the fields below need live data from the SQLite export; every other
    field's name/description/required/default comes straight from
    services.yaml, so adding a new static field never requires touching this
    function.
    """
    plans = _as_string_list(options.get("plans"))
    accounts = _as_string_list(options.get("accounts"))
    categories = _as_string_list(options.get("categories"))
    payees = _as_string_list(options.get("payees"))
    default_plan_name = options.get("default_plan_name")

    description = copy.deepcopy(_add_transaction_service_description())
    fields = description["fields"]

    # These 4 fields use a text selector in services.yaml so the form stays
    # usable if this dynamic update hasn't run yet (e.g. on first load before
    # the SQLite export syncs). Swap each one to a select selector with the
    # live options instead of mutating selector.select.options in place,
    # since there's no select selector to mutate until we set one.
    fields.update(
        {
            ATTR_PLAN_NAME: {
                **fields[ATTR_PLAN_NAME],
                "selector": {"select": {"options": plans, "mode": "dropdown"}},
                **(
                    {"default": default_plan_name}
                    if isinstance(default_plan_name, str)
                    else {}
                ),
            },
            ATTR_ACCOUNT_NAME: {
                **fields[ATTR_ACCOUNT_NAME],
                "selector": {
                    "select": {
                        "options": accounts,
                        "multiple": True,
                        "mode": "dropdown",
                    }
                },
            },
            ATTR_PAYEE_NAME: {
                **fields[ATTR_PAYEE_NAME],
                "selector": {
                    "select": {
                        "options": payees,
                        "custom_value": True,
                        "mode": "dropdown",
                    }
                },
            },
            ATTR_CATEGORY_GROUP_AND_NAME: {
                **fields[ATTR_CATEGORY_GROUP_AND_NAME],
                "selector": {"select": {"options": categories, "mode": "dropdown"}},
            },
            ATTR_DATE: {
                **fields[ATTR_DATE],
                "default": _current_local_date().isoformat(),
            },
        }
    )

    service_helper.async_set_service_schema(
        hass, DOMAIN, SERVICE_ADD_TRANSACTION, description
    )


def _as_string_list(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


@callback
def _get_runtime_data(hass: HomeAssistant) -> RuntimeData:
    """Return the configured runtime data for the single integration entry."""
    runtime_data_by_entry = cast("dict[str, RuntimeData]", hass.data.get(DOMAIN, {}))
    if len(runtime_data_by_entry) != 1:
        raise HomeAssistantError("Manager for YNAB is not configured")

    return next(iter(runtime_data_by_entry.values()))
