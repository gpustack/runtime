from __future__ import annotations as __future_annotations__

import logging

from ...detector import (
    Devices,
    ManufacturerEnum,
    detect_devices,
    filter_devices_by_manufacturer,
)
from .__types__ import (
    Config,
    ConfigContainerEdits,
    ConfigDevice,
    Generator,
    manufacturer_to_cdi_kind,
)
from .__utils__ import device_to_cdi_device_node

logger = logging.getLogger(__name__)

_CONTROL_DEVICE_PATH = "/dev/xpuctrl"
_CONTROL_DEVICE_MINOR = 255


class KunlunxinGenerator(Generator):
    """
    CDI generator for Kunlunxin XPU devices.
    """

    def __init__(self):
        super().__init__(ManufacturerEnum.KUNLUNXIN)

    def generate(
        self,
        devices: Devices | None = None,
        include_all_devices: bool = True,
    ) -> Config | None:
        """
        Generate the CDI configuration for Kunlunxin XPU devices.

        Args:
            devices:
                The detected devices.
                If None, all available devices are considered.
            include_all_devices:
                Whether to include a device entry representing all Kunlunxin devices.

        Returns:
            The Config object, or None if not supported.

        """
        if devices is None:
            devices = detect_devices(manufacturer=self.manufacturer)
        else:
            devices = filter_devices_by_manufacturer(
                devices,
                manufacturer=self.manufacturer,
            )

        if not devices:
            return None

        kind = manufacturer_to_cdi_kind(self.manufacturer)
        if not kind:
            return None

        ctrl_cdn = device_to_cdi_device_node(path=_CONTROL_DEVICE_PATH)
        if not ctrl_cdn:
            return None
        common_device_nodes = [ctrl_cdn]

        cdi_devices: list[ConfigDevice] = []
        all_device_nodes = []
        seen_names: set[str] = set()

        for dev in devices:
            if not dev:
                continue

            appendix = dev.appendix or {}
            minor = appendix.get("minor_number")
            if minor is None:
                minor = dev.index
            if (
                isinstance(minor, bool)
                or not isinstance(minor, int)
                or minor < 0
                or minor >= _CONTROL_DEVICE_MINOR
            ):
                logger.warning(
                    "Skipping Kunlunxin device %s (%s): invalid minor number %r",
                    dev.index,
                    dev.uuid,
                    minor,
                )
                continue

            cdn = device_to_cdi_device_node(path=f"/dev/xpu{minor}")
            if not cdn:
                continue

            if (
                "minor_number" in appendix
                and cdn.minor is not None
                and cdn.minor != minor
            ):
                logger.warning(
                    "Skipping Kunlunxin device %s (%s): /dev/xpu%d minor %d does not match expected %d",
                    dev.index,
                    dev.uuid,
                    minor,
                    cdn.minor,
                    minor,
                )
                continue

            all_device_nodes.append(cdn)
            cdi_container_edits = ConfigContainerEdits(device_nodes=[cdn])

            for raw_name in (str(dev.index), (dev.uuid or "").strip()):
                if not raw_name or raw_name in seen_names:
                    continue
                seen_names.add(raw_name)
                cdi_devices.append(
                    ConfigDevice(
                        name=raw_name,
                        container_edits=cdi_container_edits,
                    ),
                )

        if not cdi_devices:
            return None

        if include_all_devices and "all" not in seen_names:
            cdi_devices.append(
                ConfigDevice(
                    name="all",
                    container_edits=ConfigContainerEdits(
                        device_nodes=all_device_nodes,
                    ),
                ),
            )

        return Config(
            kind=kind,
            devices=cdi_devices,
            container_edits=ConfigContainerEdits(
                device_nodes=common_device_nodes,
            ),
        )
