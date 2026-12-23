from typing import Union
from enum import Enum


class Status(str, Enum):
    PENDING = "Pending"
    STARTING = "Starting"
    RUNNING = "Running"
    PROD_FAILED = "Prod Failed"
    DEMO_FAILED = "Demo Failed"
    CLEANUP_FAILED = "Clean-up Failed"
    CLONING_FAILED = "Cloning Failed"
    DELETED = "Deleted"
    UNKNOWN_ERROR = "Unknown Error"
    PROCESS_COMPLETED = "Process Completed"
    PARTIAL_FAILURE = "Partial Failure"
    NO_ACTION_NEEDED = "No Action Needed"


class ModuleSetupStatus(str, Enum):
    IN_PROGRESS = "In Progress"
    INSTALLED = "Installed"
    FAILED = "Failed"


class DnsConfigureStatus(str, Enum):
    DNS_INITIALIZING = "DNS Initializing"
    DNS_FAILED = "DNS failed"
    DNS_OK = "DNS OK"


AllowedStatusType = Union[Status, ModuleSetupStatus, DnsConfigureStatus]


class ServiceType(str, Enum):
    DEMO_SETUP = "demo-setup"
    PROD_SETUP = "prod-setup"
    MODULE_INSTALL = "module-install"
    DNS_SETUP = "dns-setup"
    DNS_REMOVE = "dns-remove"
    CLEANUP = "cleanup"
    CLONE = "clone"


class SetupType(str, Enum):
    DEMO = "Demo"
    PROD = "Prod"
    CLONE = "Clone"
    FREEMIUM = "Freemium"
    PREMIUM = "Premium"


class ProvisionType(str, Enum):
    BARE_METAL = "bare-metal"
    KUBERNETES = "kubernetes"


class TXNSource(str, Enum):
    API = "api"
    SCHEDULER = "scheduler"
    APP = "app"
    RABBITMQ = "rabbitmq"
