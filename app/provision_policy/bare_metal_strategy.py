"""Bare metal provisioning strategy implementation.

This module provides `BareMetalStrategy`, a concrete implementation of the
`ProvisioningStrategy` interface. It provisions environments directly on
bare-metal servers via SSH, using helper functions from the `baremetal` module.

Responsibilities:
    - Provision a new demo/setup environment on a bare-metal server.
    - Clean up (delete) an existing environment.
    - Clone an existing environment to a new company/sub-domain.

Configuration:
    The strategy relies on global `config` values:
        - `odoo_pilot_user`: SSH user for connecting to the bare-metal host.
        - `ssh_key_path`: Path to the private SSH key for authentication.
"""

from app.provision_policy.base_strategy import ProvisioningStrategy
from app.config import config
from app.provision_policy.baremetal_provisioning import baremetal
from app.provision_policy.baremetal_provisioning import custom_domain as domain_ops


class BareMetalStrategy(ProvisioningStrategy):
    """Concrete provisioning strategy for bare-metal servers."""

    def __init__(self, host: str):
        """
        Initialize a bare-metal strategy for a specific host.

        Args:
            host (str): The IP or DNS address of the bare-metal server.
        """
        self.host: str = host
        self.user: str = str(config.odoo_pilot_user)
        self.ssh_key_path: str = str(config.ssh_key_path)

    def create(self, company: str, master: str, **kwargs):
        """
        Provision a new environment on the bare-metal server.

        Args:
            company (str): Target company/sub-domain.
            master (str): Reference master database or template.
            **kwargs:
                password (str): Admin password for the setup.
                login (str): Admin login for the setup.

        Returns:
            dict: Result of the provisioning, as returned by
                  `baremetal.onboard_new_user`.
        """
        return baremetal.onboard_new_user(
            company=company,
            master=master,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
            password=str(kwargs.get("password")),
            login=str(kwargs.get("login")),
        )

    def delete(self, company: str, **kwargs):
        """
        Remove an existing environment from the bare-metal server.

        Args:
            company (str): Company/sub-domain to delete.
            **kwargs: Reserved for future use.

        Returns:
            dict: Result of the cleanup, as returned by
                  `baremetal.cleanup_user`.
        """
        return baremetal.cleanup_user(
            company=company,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
        )

    def clone(self, source: str, target: str, **kwargs):
        """
        Clone an existing environment to a new company/sub-domain.

        Args:
            source (str): Source company/sub-domain.
            target (str): Target company/sub-domain.
            **kwargs:
                password (str): Admin password for the new setup.
                login (str): Admin login for the new setup.

        Returns:
            dict: Result of the cloning, as returned by
                  `baremetal.clone_user_setup`.
        """
        return baremetal.clone_user_setup(
            source=source,
            target=target,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
            password=str(kwargs.get("password")),
            login=str(kwargs.get("login")),
        )

    def install_modules(self, company: str, modules: list[str]):
        """
        Install new modules in a existing db

        Args:
            company (str): Company/sub-domain to install module
            modules list(str): Modules list

        Returns:
            dict: Result of the cloning, as returned by
                  `baremetal.install_modules`.
        """
        return baremetal.install_modules(
            company=company,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
            modules=modules,
        )

    def set_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """
        Serve a company's custom domain: nginx config copied from the workspace's
        config, HTTPS certificate (certbot), web.base.url.

        Returns:
            dict: ``status`` 'success' or 'error' (with ``error``), as returned by
                  `domain_ops.setup_custom_domain`.
        """
        return domain_ops.setup_custom_domain(
            company=company,
            custom_domain=custom_domain,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
        )

    def remove_custom_dns(self, company: str, custom_domain: str, **kwargs):
        """
        Stop serving a company's custom domain (nginx config, certificate) and set
        web.base.url back to the subdomain.
        """
        return domain_ops.remove_custom_domain(
            company=company,
            custom_domain=custom_domain,
            host=self.host,
            user=self.user,
            ssh_key_path=self.ssh_key_path,
        )
