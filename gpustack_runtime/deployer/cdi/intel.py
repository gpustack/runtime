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


class IntelGenerator(Generator):
    """
    CDI generator for Intel devices (i915/xe DRM nodes).

    Each device is named by its uuid, e.g. `0000-2b-00-0-0xe211`, matching the
    `machine` naming of `intel-cdi-specs-generator --naming machine` and the
    Intel GPU resource driver. Only `/dev/dri/{card,renderD}*` device nodes are
    emitted, which is sufficient for uuid addressing by the deployers, so no
    index name or `all` entry is generated.

    The output file is named after the kind (`intel.com-gpu.yaml`): it replaces
    an existing spec of the same name in the same directory, and follows CDI
    directory precedence when another spec for the same kind lives in a
    different directory (e.g. `/etc/cdi` vs `/var/run/cdi`).
    """

    def __init__(self):
        super().__init__(ManufacturerEnum.INTEL)

    def generate(
        self,
        devices: Devices | None = None,
        include_all_devices: bool = True,
    ) -> Config | None:
        """
        Generate the CDI configuration for Intel devices.

        Args:
            devices:
                The detected devices.
                If None, all available devices are considered.
            include_all_devices:
                Ignored: Intel's own spec has no entry for all devices.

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

        for dev in devices:
            if not dev:
                continue

            appendix = dev.appendix or {}
            device_nodes = []
            for prefix, key in (("card", "card_id"), ("renderD", "renderd_id")):
                node_id = appendix.get(key)
                if node_id is None:
                    continue
                cdn = device_to_cdi_device_node(path=f"/dev/dri/{prefix}{node_id}")
                if cdn:
                    device_nodes.append(cdn)

            if not device_nodes:
                logger.warning(
                    "Skipping Intel device %s (%s): no /dev/dri device nodes found",
                    dev.index,
                    dev.uuid,
                )
                continue

            cdi_devices.append(
                ConfigDevice(
                    name=dev.uuid,
                    container_edits=ConfigContainerEdits(device_nodes=device_nodes),
                ),
            )

        if not cdi_devices:
            logger.warning(
                "No Intel CDI devices generated for %d detected device(s)",
                len(devices),
            )
            return None

        return Config(
            kind=kind,
            devices=cdi_devices,
        )
