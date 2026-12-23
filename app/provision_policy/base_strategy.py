"""Base provisioning strategy interface.

Defines the abstract contract that all provisioning strategies must follow.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any


class ProvisioningStrategy(ABC):
    """Abstract base class for all provisioning strategies."""

    @abstractmethod
    def create(self, company: str, master: str, **kwargs) -> Dict[str, Any]:
        """Provision a new environment for a company."""
        raise NotImplementedError

    @abstractmethod
    def delete(self, company: str, **kwargs) -> Dict[str, Any]:
        """Decommission (delete) an existing environment."""
        raise NotImplementedError

    @abstractmethod
    def clone(self, source: str, target: str, **kwargs) -> Dict[str, Any]:
        """Clone an existing environment into a new target."""
        raise NotImplementedError

    @abstractmethod
    def install_modules(self, company: str, modules: list[str]):
        """Install new modules in a existing db"""
        raise NotImplementedError

    @abstractmethod
    def set_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """Set custom dns for a company"""
        raise NotImplementedError

    @abstractmethod
    def remove_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """Stop serving a company's custom domain"""
        raise NotImplementedError
