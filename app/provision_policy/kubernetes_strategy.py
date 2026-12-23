"""Kubernetes provisioning strategy implementation.

This module provides `KubernetesStrategy`, a concrete implementation of the
`ProvisioningStrategy` interface. It provisions environments inside a
Kubernetes cluster by delegating operations to the `k8s` module.

Responsibilities:
    - Provision a new demo/setup environment in Kubernetes.
    - Clean up (delete) an existing environment.
    - Clone an existing environment into a new namespace/company.

Unlike the bare-metal strategy, this does not require SSH access — it relies
on Kubernetes-native APIs through the `k8s` utility functions.
"""

from app.provision_policy import k8s
from app.provision_policy.base_strategy import ProvisioningStrategy


class KubernetesStrategy(ProvisioningStrategy):
    """Concrete provisioning strategy for Kubernetes-based environments."""

    def create(self, company: str, master: str, **kwargs):
        """
        Provision a new environment in Kubernetes.

        Args:
            company (str): Target company/sub-domain.
            master (str): Reference master database or template.
            **kwargs:
                password (str): Admin password for the setup.
                login (str): Admin login for the setup.

        Returns:
            dict: Result of the provisioning, as returned by
                  `k8s.onboard_new_user`.
        """
        return k8s.onboard_new_user(
            company=company,
            master=master,
            password=str(kwargs.get("password")),
            login=str(kwargs.get("login")),
        )

    def delete(self, company: str, **kwargs):
        """
        Remove an existing environment from Kubernetes.

        Args:
            company (str): Company/sub-domain to delete.
            **kwargs: Reserved for future use.

        Returns:
            dict: Result of the cleanup, as returned by `k8s.cleanup_user`.
        """
        return k8s.cleanup_user(company=company)

    def clone(self, source: str, target: str, **kwargs):
        """
        Clone an existing environment to a new company/sub-domain in Kubernetes.

        Args:
            source (str): Source company/sub-domain.
            target (str): Target company/sub-domain.
            **kwargs:
                password (str): Admin password for the new setup.
                login (str): Admin login for the new setup.

        Returns:
            dict: Result of the cloning, as returned by
                  `k8s.clone_user_setup`.
        """
        return k8s.clone_user_setup(
            source=source,
            target=target,
            password=str(kwargs.get("password")),
            login=str(kwargs.get("login")),
        )

    def install_modules(self, company: str, modules: list[str]):
        """
        install module in a clients db
        """
        raise NotImplementedError

    def set_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """
        set custom dns for a company
        """
        raise NotImplementedError

    def remove_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """
        remove a company's custom dns
        """
        raise NotImplementedError
