"""Platform for sensor integration."""

import asyncio
import logging
import re
import serial
import threading

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    EVENT_HOMEASSISTANT_STOP,
    UnitOfPower,
    UnitOfEnergy
)

from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import (
    CoordinatorEntity,
    DataUpdateCoordinator,
)

_LOGGER = logging.getLogger(__name__)

async def async_setup_entry(
    hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback
) -> bool:
    """Set up a config entry."""
    coordinator = ObisD0Coordinator(hass, entry.data["tty_device"])

    # Fetch initial data so we have data when entities subscribe
    #
    # If the refresh fails, async_config_entry_first_refresh will
    # raise ConfigEntryNotReady and setup will try again later
    #
    # If you do not want to retry setup on failure, use
    # coordinator.async_refresh() instead
    #
    await coordinator.async_config_entry_first_refresh()

    hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, coordinator.stop)

    async_add_entities(
        [
            ObisD0Entity(
                coordinator=coordinator,
                name="Positive Active Energy Total",
                unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
                device_class=SensorDeviceClass.ENERGY,
                state_class=SensorStateClass.TOTAL_INCREASING,
                identifier="Positive_Active_Energy_Total",
            ),
            ObisD0Entity(
                coordinator=coordinator,
                name="Negative Active Energy Total",
                unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
                device_class=SensorDeviceClass.ENERGY,
                state_class=SensorStateClass.TOTAL_INCREASING,
                identifier="Negative_Active_Energy_Total",
            ),
            ObisD0Entity(
                coordinator=coordinator,
                name="Sum Active Instantaneous Power",
                unit_of_measurement=UnitOfPower.WATT,
                device_class=SensorDeviceClass.POWER,
                state_class=SensorStateClass.MEASUREMENT,
                identifier="Sum_Active_Instantaneous_Power",
            )
        ]
    )


class ObisD0Coordinator(DataUpdateCoordinator):
    """The OBIS-D0 data update coordinator."""

    OBIS_RE = re.compile(r'^(?P<id>.*\*\d*)\((?P<val>[\-0-9.]*)\*(?P<unit>.*)\)')

    OBIS_MAP = {
        # Electricity - delivered / received
        "1-0:1.8.0*255": "Positive_Active_Energy_Total",
        "1-0:2.8.0*255": "Negative_Active_Energy_Total",
        "1-0:1.8.1*255": "Zählerstand zu +A, Tarif 1",
        "1-0:1.8.2*255": "Zählerstand zu +A, Tarif 2",

        # Alternate/other phase power identifiers (verify with your meter)
        "1-0:16.7.0*255": "Sum_Active_Instantaneous_Power",
        "1-0:36.7.0*255": "Momentane Leistung in Phase L1",
        "1-0:56.7.0*255": "Momentane Leistung in Phase L2",
        "1-0:76.7.0*255": "Momentane Leistung in Phase L3",

        # Meter info
        "1-0:96.5.0*255": "Meter status / vendor specific (verify)",
        "0-0:96.8.0*255": "Meter signature / vendor specific (verify)"
    }

    def __init__(self, hass: HomeAssistant, tty_device: str) -> None:
        """Initialize my coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            # Name of the data. For logging purposes.
            name="OBIS-D0 Energy Meter",
        )

        self._tty_device = tty_device
        self._thread = None
        self._stop_event = None
        self._consumer_task = None

    async def _async_setup(self) -> None:
        """Do initialization logic."""
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()
        self._stop_event = threading.Event()

        self._thread = threading.Thread(target=self._worker, args=(loop, queue, self._stop_event, self._tty_device), daemon=True)
        self._thread.start()

        # Start consumer task
        self._consumer_task = asyncio.create_task(self._consumer(queue))

    async def _async_update_data(self):
        """Fetch data from API endpoint.

        This is the place to pre-process the data to lookup tables
        so entities can quickly look up their data.
        """
        pass

    def _worker(self, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue, stop_event: threading.Event, port: str | None = None):
        """Worker thread function.

        Reads and parses data from the serial port and eventually posts it to the queue.
        Regularly checks stop_event to know when to stop.
        """
        try:
            ser = serial.Serial(port, baudrate=9600, bytesize=serial.SEVENBITS,
                                parity=serial.PARITY_EVEN, stopbits=serial.STOPBITS_ONE, timeout=1)
            ser.readline() # Skip first line (might be incomplete)

            data = {}
            while not stop_event.is_set():
                raw = ser.readline()  # bytes
                if self._parse_line(raw.decode("ascii"), data):
                    loop.call_soon_threadsafe(queue.put_nowait, data)
                    data = {}
        except Exception as exc:
            loop.call_soon_threadsafe(queue.put_nowait, b"__ERROR__:" + str(exc).encode("utf-8"))
        finally:
            # Send sentinel to indicate end of data
            loop.call_soon_threadsafe(queue.put_nowait, None)

    def _parse_line(self, line: str, data: dict) -> bool:
        """Parse a line of OBIS-D0 data."""
        if (line.startswith('/')):
            pass
        elif (line.startswith('!')):
            return True
        else:
            match_re = self.OBIS_RE.search(line)
            if match_re:
                obis_id = match_re.group('id')
                name = self.OBIS_MAP.get(obis_id, "Unknown")
                value = float(match_re.group('val'))
                unit = match_re.group('unit')

                data[name] = (value, unit)

        return False

    async def stop(self):
        """Stops worker thread."""
        self._stop_event.set()
        await asyncio.to_thread(self._thread.join)

        # Wait until consumer processed the sentinel
        await self._consumer_task

    async def _consumer(self, queue: asyncio.Queue):
        """Async consumer processes queue data."""
        while True:
            data = await queue.get()
            
            if isinstance(data, dict):
                self.async_set_updated_data(data)
            elif data is None:  # Sentinel
                break
            elif isinstance(data, str):
                _LOGGER.error(f"Error: {data}")


class ObisD0Entity(CoordinatorEntity, SensorEntity):
    """OBIS-D0 energy meter entity.

    The CoordinatorEntity class provides:
      should_poll
      async_update
      async_added_to_hass
      available

    """

    _attr_state_class = SensorStateClass.MEASUREMENT

    def __init__(
        self,
        coordinator: DataUpdateCoordinator,
        name: str,
        unit_of_measurement,
        device_class: SensorDeviceClass,
        state_class: SensorStateClass,
        identifier: str,
    ) -> None:
        """Pass coordinator to CoordinatorEntity."""
        super().__init__(coordinator)
        self._attr_name = name
        self._attr_native_unit_of_measurement = unit_of_measurement
        self._attr_device_class = device_class
        self._attr_state_class = state_class
        self._identifier = identifier
        
        self._acc_value = 0.0
        self._last_sign = True # True for positive values
        self._num_values = 0

    @callback
    def _handle_coordinator_update(self) -> None:
        """Handle updated data from the coordinator."""
        value = self.coordinator.data[self._identifier][0]
        unit_of_measurement = self.coordinator.data[self._identifier][1]

        if (value >= 0) != self._last_sign:
            # Sign change detected, reset smoothing
            self._last_sign = (value >= 0)
            self._acc_value = 0.0
            self._num_values = 0
        else:
            self._num_values += 1
            self._acc_value += value

            if self._num_values >= 5:
                value = self._acc_value / self._num_values
                self._acc_value = 0.0
                self._num_values = 0
            else:
                return
            
        self._attr_native_value = value
        self._attr_native_unit_of_measurement = unit_of_measurement
        self.async_write_ha_state()
