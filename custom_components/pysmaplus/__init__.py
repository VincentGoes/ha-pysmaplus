"""The sma integration."""

from __future__ import annotations

from asyncio import CancelledError
from datetime import timedelta
import logging
from typing import TYPE_CHECKING, Any
import pysmaplus as pysma
import voluptuous as vol
from pysmaplus import Device
from pysmaplus.device_speedwire import SMAspeedwireINV
from homeassistant.components import network

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_HOST,
    CONF_PASSWORD,
    CONF_SCAN_INTERVAL,
    CONF_SSL,
    CONF_VERIFY_SSL,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.typing import ConfigType
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from .services import setup_services

from .const import (
    CONF_GROUP,
    CONF_ACCESS,
    CONF_ENERGY_METER_BIND_TO_ALL_INTERFACES,
    CONF_SCAN_INTERVAL,
    CONF_DEVICE,
    CONF_RETRIES,
    DOMAIN,
    PLATFORMS,
    PYSMA_COORDINATOR,
    PYSMA_DEVICE_INFO,
    PYSMA_OBJECT,
    PYSMA_REMOVE_LISTENER,
    PYSMA_SENSORS,
    PYSMA_ENTITIES,
    PYSMA_DEVICEID,
)


_LOGGER = logging.getLogger(__name__)

CONFIG_SCHEMA = vol.Schema(
    {
        DOMAIN: vol.Schema(
            {vol.Optional(CONF_ENERGY_METER_BIND_TO_ALL_INTERFACES, default=False): cv.boolean}
        )
    },
    extra=vol.ALLOW_EXTRA,
)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up global options from configuration.yaml."""
    conf = config.get(DOMAIN) or {}
    hass.data.setdefault(DOMAIN, {})[CONF_ENERGY_METER_BIND_TO_ALL_INTERFACES] = conf.get(CONF_ENERGY_METER_BIND_TO_ALL_INTERFACES, False)
    return True


async def _async_close_device(sma: Device) -> None:
    """Close a session, including an interrupted classic Speedwire query."""
    if not isinstance(sma, SMAspeedwireINV):
        await sma.close_session()
        return

    # pysma-plus 0.5.7 leaves the old protocol installed after close_session().
    # Stop its pending query before logoff so retries cannot overlap the next poll.
    transport, protocol = sma._transport, sma._protocol
    if protocol is not None:
        if protocol.future is not None:
            protocol.future.cancel()
            protocol.future = None
        if protocol._commandFuture is not None:
            protocol._commandFuture.cancel()
    try:
        await sma.close_session()
    finally:
        if transport is not None and not transport.is_closing():
            transport.close()
        sma._transport = None
        sma._protocol = None


async def getPysmaInstance(hass: HomeAssistant, data: dict[str, Any]) -> Device:
    """Returns a pysma Instance"""
    url = None
    session = None
    if data[CONF_ACCESS] == "speedwireinv" or data[CONF_ACCESS] == "speedwireinvV2":
        url = data[CONF_HOST]
    elif data[CONF_ACCESS] == "webconnect":
        protocol = "https" if data[CONF_SSL] else "http"
        url = f"{protocol}://{data[CONF_HOST]}"
        session = async_get_clientsession(hass, verify_ssl=data[CONF_VERIFY_SSL])
    elif CONF_SSL in data and CONF_HOST in data:
        url = {data[CONF_HOST]}
        protocol = "https" if data[CONF_SSL] else "http"
        if "://" not in url:
            url = f"{protocol}://{data[CONF_HOST]}"
        session = async_get_clientsession(hass, verify_ssl=data[CONF_VERIFY_SSL])
    am = data[CONF_ACCESS]
    if am == "speedwire":
        am = "speedwireem"

    _LOGGER.info(
        f"Creating new pysma-Device [Session: {(session is not None)}, Verify-SSL: {data[CONF_VERIFY_SSL]}, Url: {url}, User/Group: {data[CONF_GROUP]}, Accessmethod: {am}]"
    )
    sma = pysma.getDevice(
        session,
        url,
        password=data[CONF_PASSWORD],
        groupuser=data[CONF_GROUP],
        accessmethod=am,
    )

    # Options for Speedwire
    if am == "speedwireinv":
        retries = data.get(CONF_RETRIES, 0)
        options = {"overallTimeout": 15}
        if retries > 0:
            options["loginRetries"] = retries
        sma.set_options(options)

    # Adding Bindingaddresses for energy meter multicast
    if am == "speedwireem" and not hass.data.get(DOMAIN, {}).get(CONF_ENERGY_METER_BIND_TO_ALL_INTERFACES, False):
        addrs = []
        adapters = await network.async_get_adapters(hass)
        for adapter in adapters:
            if not adapter["enabled"]:
                continue
            for ip_info in adapter["ipv4"]:
                addrs.append(ip_info["address"])
        _LOGGER.info("Binding Addr: " + ",".join(addrs))
        sma.set_options({"bindingaddr": ",".join(addrs)})
    try:
        await sma.new_session()
    except (Exception, CancelledError):
        if am == "speedwireinv":
            await _async_close_device(sma)
        raise
    return sma


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up sma from a config entry."""
    access = entry.data[CONF_ACCESS]
    device_id = entry.data[CONF_DEVICE]
    classic_speedwire = access == "speedwireinv"
    sma = None
    try:
        sma = await getPysmaInstance(hass, entry.data)
        if not classic_speedwire:
            await sma.new_session()
        device_list = await sma.device_list()
        if classic_speedwire and (
            (identity := device_list.get(device_id)) is None
            or identity.name == "Unknown type (0)"
            or identity.type == "Unknown device (0)"
        ):
            raise pysma.exceptions.SmaReadException(
                "Classic Speedwire has not returned the inverter's identity"
            )
        sma_device_info = device_list[device_id]
        sensor_def = await sma.get_sensors(device_id)
    except (
        pysma.exceptions.SmaReadException,
        pysma.exceptions.SmaConnectionException,
        pysma.exceptions.SmaMulticastReceiveException,
        TimeoutError,
    ) as exc:
        if classic_speedwire and sma is not None:
            await _async_close_device(sma)
        raise ConfigEntryNotReady(str(exc)) from exc
    except (Exception, CancelledError):
        if classic_speedwire and sma is not None:
            await _async_close_device(sma)
        raise

    if TYPE_CHECKING:
        assert entry.unique_id

    # Create HA-DeviceInfo object from sma_device_info
    device_info = DeviceInfo(
        #        configuration_url=url,
        configuration_url=None,
        identifiers={(DOMAIN, entry.unique_id)},
        manufacturer=(
            str(sma_device_info.manufacturer)
            if sma_device_info.manufacturer is not None
            else None
        ),
        model=str(sma_device_info.type),
        name=sma_device_info.name,
        sw_version=sma_device_info.sw_version,
    )

    scan_interval = entry.options.get(CONF_SCAN_INTERVAL, entry.data[CONF_SCAN_INTERVAL])
    retry_delay = 0

    async def async_update_data():
        """Update the used SMA sensors."""
        nonlocal retry_delay
        try:
            if retry_delay:
                await sma.new_session()
            await sma.read(sensor_def, device_id)
            if isinstance(sma, SMAspeedwireINV) and not sma.known_sensors():
                raise pysma.exceptions.SmaReadException(
                    "Classic Speedwire returned no sensor data"
                )
        except (
            pysma.exceptions.SmaAuthenticationException,
            pysma.exceptions.SmaReadException,
            pysma.exceptions.SmaConnectionException,
            TimeoutError,
        ) as exc:
            if classic_speedwire:
                retry_delay = min(
                    retry_delay * 2 or max(1, scan_interval), max(900, scan_interval)
                )
                await _async_close_device(sma)
                raise UpdateFailed(
                    f"Classic Speedwire update failed for {device_id}: {exc or type(exc).__name__}; "
                    f"retry in {retry_delay}s",
                    retry_after=retry_delay,
                ) from exc
            _LOGGER.warning("SMA update failed for %s/%s: %s", access, device_id, exc)
            raise UpdateFailed(exc) from exc
        retry_delay = 0

    coordinator = DataUpdateCoordinator(
        hass,
        _LOGGER,
        name="pysmaplus",
        update_method=async_update_data,
        update_interval=timedelta(seconds=scan_interval),
        always_update=True,
    )

    try:
        await coordinator.async_config_entry_first_refresh()
    except ConfigEntryNotReady:
        await _async_close_device(sma)
        raise

    # Ensure we logout on shutdown
    async def async_close_session(event):
        """Close the session."""
        await _async_close_device(sma)

    remove_stop_listener = hass.bus.async_listen_once(
        EVENT_HOMEASSISTANT_STOP, async_close_session
    )

    hass.data.setdefault(DOMAIN, {})
    hass.data[DOMAIN][entry.entry_id] = {
        PYSMA_OBJECT: sma,
        PYSMA_COORDINATOR: coordinator,
        PYSMA_SENSORS: sensor_def,
        PYSMA_REMOVE_LISTENER: remove_stop_listener,
        PYSMA_DEVICE_INFO: device_info,
        PYSMA_ENTITIES: [],
        PYSMA_DEVICEID: entry.data[CONF_DEVICE],
    }

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    setup_services(hass)

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        data = hass.data[DOMAIN].pop(entry.entry_id)
        await _async_close_device(data[PYSMA_OBJECT])
        data[PYSMA_REMOVE_LISTENER]()

    return unload_ok


async def async_migrate_entry(hass, config_entry: ConfigEntry):
    """Migrate old entry."""
    _LOGGER.error(
        "Migrating configuration from version %s.%s",
        config_entry.version,
        config_entry.minor_version,
    )

    if config_entry.version > 2:
        return False

    if config_entry.version == 1:

        # Add Device and Scan_interval to config
        new_data = {**config_entry.data}
        sma = await getPysmaInstance(hass, new_data)
        device_info = await sma.device_info()
        await sma.close_session()
        if "id" not in device_info:
            _LOGGER.error("Can not migrate! %s %s", config_entry, device_info)
            return False
        new_data[CONF_DEVICE] = device_info["id"]
        new_data[CONF_SCAN_INTERVAL] = 5
        hass.config_entries.async_update_entry(
            config_entry, data=new_data, minor_version=0, version=2
        )

        _LOGGER.error(
            "Migration to configuration version %s.%s successful",
            config_entry.version,
            config_entry.minor_version,
        )
    return True
