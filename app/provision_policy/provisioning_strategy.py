"""Provisioning strategy factory.

Selects and returns the appropriate provisioning strategy implementation
(bare metal or Kubernetes) based on the requested ProvisionType.
"""

from app.enums import ProvisionType
from app.provision_policy.bare_metal_strategy import BareMetalStrategy
from app.provision_policy.kubernetes_strategy import KubernetesStrategy
from app.provision_policy.base_strategy import ProvisioningStrategy


def get_strategy(provision_type: ProvisionType, **kwargs) -> ProvisioningStrategy:
    """
    Factory function for selecting a provisioning strategy.

    Args:
        provision_type (ProvisionType): Type of provisioning to perform.
        **kwargs: Extra parameters required for some strategies.

    Returns:
        ProvisioningStrategy: A concrete strategy instance.

    Raises:
        ValueError: If the provision type is unsupported.
    """
    if provision_type == ProvisionType.BARE_METAL:
        host: str = str(kwargs.get("host"))
        if not host:
            raise ValueError("host is required for bare metal provisioning")
        return BareMetalStrategy(host=host)
    elif provision_type == ProvisionType.KUBERNETES:
        return KubernetesStrategy()
    else:
        raise ValueError(f"Unsupported provision_type: {provision_type}")
