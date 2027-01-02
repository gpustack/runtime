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


class BirenGenerator(Generator):
    """
    CDI generator for Biren devices.
    """

    def __init__(self):
        super().__init__(ManufacturerEnum.BIREN)

    def generate(
        self,
        devices: Devices | None = None,
        include_all_devices: bool = True,
    ) -> Config | None:
        """
        Generate the CDI configuration for Biren devices.

        Args:
            devices:
                The detected devices.
                If None, all available devices are considered.
            include_all_devices:
                Whether to include a device entry that represents all Biren devices.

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

        cdi_devices: list[ConfigDevice] = []
        all_device_nodes = []
        seen_names: set[str] = set()
        seen_node_paths: set[str] = set()

        for dev in devices:
            if not dev:
                continue

            node_id = (dev.appendix or {}).get("node_id", dev.index)
            if node_id is None:
                node_id = dev.index

            cdn = device_to_cdi_device_node(
                path=f"/dev/biren/card_{node_id}",
            )
            if not cdn:
                continue

            if cdn.path not in seen_node_paths:
                seen_node_paths.add(cdn.path)
                all_device_nodes.append(cdn)

            cdi_container_edits = ConfigContainerEdits(
                device_nodes=[cdn],
            )

            card_name = f"card_{node_id}"
            if card_name in seen_names:
                logger.warning(
                    "Skipping duplicate Biren CDI device name %s for device %s (%s)",
                    card_name,
                    dev.index,
                    dev.uuid,
                )
            else:
                seen_names.add(card_name)
                cdi_devices.append(
                    ConfigDevice(
                        name=card_name,
                        container_edits=cdi_container_edits,
                    ),
                )

            uuid_name = (dev.uuid or "").strip()
            if uuid_name and uuid_name not in seen_names:
                seen_names.add(uuid_name)
                cdi_devices.append(
                    ConfigDevice(
                        name=uuid_name,
                        container_edits=cdi_container_edits,
                    ),
                )

        if not cdi_devices:
            return None

        if include_all_devices and "all" not in seen_names:
            seen_names.add("all")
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
        )
