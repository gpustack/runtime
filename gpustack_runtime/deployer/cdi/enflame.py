from __future__ import annotations as __future_annotations__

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
    manufacturer_to_runtime_env,
)
from .__utils__ import device_to_cdi_device_node


class EnflameGenerator(Generator):
    """
    CDI generator for Enflame devices.
    """

    def __init__(self):
        super().__init__(ManufacturerEnum.ENFLAME)

    def generate(
        self,
        devices: Devices | None = None,
        include_all_devices: bool = True,
    ) -> Config | None:
        """
        Generate the CDI configuration for Enflame devices.

        Args:
            devices:
                The detected devices.
                If None, all available devices are considered.
            include_all_devices:
                Whether to include a device entry that represents all Enflame devices.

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

        common_device_nodes = []
        for p in [
            "/dev/gcuctl",
        ]:
            cdn = device_to_cdi_device_node(path=p)
            if cdn:
                common_device_nodes.append(cdn)
        if not common_device_nodes:
            return None

        cdi_devices: list[ConfigDevice] = []
        all_device_nodes = []
        seen_names: set[str] = set()

        for dev in devices:
            if not dev:
                continue

            minor = (dev.appendix or {}).get("minor_number")
            if minor is None:
                minor = dev.index

            cdn = device_to_cdi_device_node(path=f"/dev/gcu{minor}")
            if not cdn:
                continue

            all_device_nodes.append(cdn)
            cdi_container_edits = ConfigContainerEdits(device_nodes=[cdn])

            # Emit only str(minor) and distinct non-empty UUID so shifted or
            # swapped minor numbers never collide with Device.index.
            for dev_name in (str(minor), (dev.uuid or "").strip()):
                if not dev_name or dev_name in seen_names:
                    continue
                seen_names.add(dev_name)
                cdi_devices.append(
                    ConfigDevice(
                        name=dev_name,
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

        runtime_env = manufacturer_to_runtime_env(self.manufacturer)
        container_edits_env = [f"{runtime_env}=void"] if runtime_env else None

        return Config(
            kind=kind,
            devices=cdi_devices,
            container_edits=ConfigContainerEdits(
                env=container_edits_env,
                device_nodes=common_device_nodes,
            ),
        )
