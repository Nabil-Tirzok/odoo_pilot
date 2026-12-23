"""Custom domains for bare-metal workspaces (pilot actions dns-setup / dns-remove).

A customer points their own domain (e.g. ``erp.theirshop.com``) to our nginx host
with a DNS A record. Pilot then makes the domain serve the customer's workspace:

setup (``setup_custom_domain``), on NGINX_HOST over SSH:
    1. read the workspace's own nginx config ``<conf dir>/<company>.<BASE_DOMAIN>.conf``;
    2. with HTTPS on: put a temporary port-80 config for the domain in place that only
       answers Let's Encrypt's challenge, reload nginx and get a certificate with
       ``certbot certonly --webroot``;
    3. write ``<conf dir>/<domain>.conf``: a copy of the workspace config with the
       domain as server name, its own upstream names and the domain's certificate;
       nginx -t, reload;
    4. set the workspace database's ``web.base.url`` to the domain.
    The workspace config is never changed: the subdomain keeps working.
    Any failure puts back what was there before and reloads nginx.

remove (``remove_custom_domain``):
    removes ``<domain>.conf`` (and ``tzk-dom-<domain>.conf``, the name used by the
    older domain_auto.py script), reloads nginx, deletes the certificate and sets
    ``web.base.url`` back to the subdomain.

The copy is made from the workspace's live config rather than from the template so
that whatever that config carries on the server (ports, pause guard, headers) carries
over to the custom domain too.
"""

import logging
import os
import re
import shlex
import time
from typing import Any, Dict, List, Optional

from app.config import config as app_config
from app.provision_policy.baremetal_provisioning.utils.odoo import (
    set_and_freeze_base_url,
)
from app.provision_policy.baremetal_provisioning.utils.ssh import (
    create_ssh_connection,
    execute_ssh_command,
)

_logger = logging.getLogger(__name__)

DOMAIN_RE = re.compile(
    r"^(?=.{4,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$"
)
COMPANY_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,61}[a-z0-9]$")
ACME_PATH = "/.well-known/acme-challenge/"
MARKER = "# Managed by odoo_pilot (custom domain)"


class CustomDomainError(RuntimeError):
    """A step failed; the message is sent back to the portal."""


# ------------------------------------------------------------------
#  Validation and config building (no SSH: unit-tested)
# ------------------------------------------------------------------
def validate_domain(domain: str) -> str:
    d = (domain or "").strip().lower().rstrip(".")
    if not DOMAIN_RE.match(d):
        raise CustomDomainError(f"Invalid domain name: {domain!r}")
    return d


def validate_company(company: str) -> str:
    c = (company or "").strip()
    if not COMPANY_RE.match(c):
        raise CustomDomainError(f"Invalid workspace name: {company!r}")
    return c


def _token(value: str) -> str:
    """Regex matching ``value`` as a whole nginx token (not part of a longer name)."""
    return r"(?<![\w.-])" + re.escape(value) + r"(?![\w.-])"


def _acme_location(webroot: str) -> str:
    return (
        f"    location ^~ {ACME_PATH} {{\n"
        f"        root {webroot};\n"
        f'        default_type "text/plain";\n'
        f"    }}\n"
    )


def acme_only_conf(domain: str, webroot: str) -> str:
    """Temporary port-80 config: answers Let's Encrypt's challenge, nothing else."""
    return (
        f"{MARKER}: {domain} (temporary, while getting the certificate)\n"
        f"server {{\n"
        f"    listen 80;\n"
        f"    server_name {domain};\n"
        f"{_acme_location(webroot)}"
        f"    location / {{\n"
        f"        return 404;\n"
        f"    }}\n"
        f"}}\n"
    )


def build_domain_conf(
    workspace_conf: str,
    workspace_host: str,
    domain: str,
    company: str,
    cert_dir: Optional[str],
    webroot: str,
) -> str:
    """Turn the workspace's nginx config into the config for ``domain``.

    * every ``upstream`` gets a name of its own (nginx refuses duplicate names);
    * the workspace host name becomes the domain (server_name, ``if ($host = ...)``);
    * with ``cert_dir``: certificate lines point to the domain's certificate (added,
      with ``listen 443 ssl``, if the workspace config has none);
    * each server block gets the ACME challenge location, for certificate renewals.
    The X-TZK-DB header (which database to open) is left as it is.
    """
    text = workspace_conf
    if not re.search(_token(workspace_host), text):
        raise CustomDomainError(
            f"The workspace nginx config does not serve {workspace_host}"
        )

    suffix = "_" + re.sub(r"[^a-z0-9]", "_", domain)
    for name in re.findall(r"^\s*upstream\s+([^\s{]+)\s*\{", text, flags=re.M):
        text = re.sub(_token(name), name + suffix, text)

    text = re.sub(_token(workspace_host), domain, text)

    if cert_dir:
        fullchain = os.path.join(cert_dir, "fullchain.pem")
        privkey = os.path.join(cert_dir, "privkey.pem")
        if re.search(r"^\s*ssl_certificate\s", text, flags=re.M):
            text = re.sub(
                r"^(\s*)ssl_certificate_key\s+[^;]+;",
                lambda m: f"{m.group(1)}ssl_certificate_key {privkey};",
                text,
                flags=re.M,
            )
            text = re.sub(
                r"^(\s*)ssl_certificate\s+[^;]+;",
                lambda m: f"{m.group(1)}ssl_certificate {fullchain};",
                text,
                flags=re.M,
            )
        else:
            # workspace served over plain http: serve the domain on 443 as well
            text = re.sub(
                r"^(\s*)server_name\s+" + re.escape(domain) + r"\s*;",
                lambda m: (
                    f"{m.group(0)}\n{m.group(1)}listen 443 ssl;\n"
                    f"{m.group(1)}ssl_certificate {fullchain};\n"
                    f"{m.group(1)}ssl_certificate_key {privkey};"
                ),
                text,
                count=1,
                flags=re.M,
            )

    if ACME_PATH not in text:
        text = re.sub(
            r"^(\s*)server_name\s+" + re.escape(domain) + r"\s*;[^\n]*\n",
            lambda m: m.group(0) + _acme_location(webroot),
            text,
            flags=re.M,
        )

    header = (
        f"{MARKER}: {domain} -> workspace {company}\n"
        f"# Copied from {workspace_host}.conf; remove with pilot's dns-remove.\n"
    )
    return header + text


# ------------------------------------------------------------------
#  Remote helpers
# ------------------------------------------------------------------
class _Remote:
    """Commands and files on the nginx host."""

    def __init__(self, host: str, user: str, ssh_key_path: str):
        self.host = host
        self.ssh = create_ssh_connection(host, user, ssh_key_path)
        self._sftp = None

    @property
    def sftp(self):
        if self._sftp is None:
            self._sftp = self.ssh.open_sftp()
        return self._sftp

    def run(self, cmd: str, what: str, timeout: int = 60) -> str:
        code, out, err = execute_ssh_command(self.ssh, cmd, timeout=timeout)
        if code != 0:
            detail = (err or out or "no output").strip().splitlines()[-6:]
            raise CustomDomainError(f"{what} failed: " + " | ".join(detail))
        return out

    def exists(self, path: str) -> bool:
        try:
            self.sftp.stat(path)
            return True
        except IOError:
            return False

    def read(self, path: str) -> Optional[str]:
        try:
            with self.sftp.open(path, "r") as fh:
                return fh.read().decode()
        except IOError:
            return None

    def write(self, path: str, text: str) -> None:
        with self.sftp.open(path, "w") as fh:
            fh.write(text.encode())

    def move(self, src: str, dst: str) -> None:
        self.run(f"mv -f {shlex.quote(src)} {shlex.quote(dst)}", f"Moving {src}")

    def remove(self, path: str) -> None:
        self.run(f"rm -f {shlex.quote(path)}", f"Removing {path}")

    def test_and_reload(self) -> None:
        self.run(app_config.nginx_test_command, "nginx config test", timeout=30)
        self.run(app_config.nginx_reload_command, "nginx reload", timeout=30)

    def close(self) -> None:
        for conn in (self._sftp, self.ssh):
            try:
                if conn:
                    conn.close()
            except Exception:  # pragma: no cover
                pass


def _paths(company: str, domain: str) -> Dict[str, str]:
    conf_dir = str(app_config.nginx_conf_folder)
    workspace_host = f"{company}.{app_config.base_domain}"
    return {
        "conf_dir": conf_dir,
        "workspace_host": workspace_host,
        "workspace_conf": os.path.join(conf_dir, f"{workspace_host}.conf"),
        "domain_conf": os.path.join(conf_dir, f"{domain}.conf"),
        "legacy_conf": os.path.join(conf_dir, f"tzk-dom-{domain}.conf"),
    }


def _other_configs_serving(remote: _Remote, conf_dir: str, domain: str, own: List[str]) -> List[str]:
    """Config files (other than ``own``) that already have ``domain`` as a server name."""
    pattern = r"server_name[^;]*[[:space:]]" + re.escape(domain) + r"([[:space:]]|;)"
    cmd = (
        f"grep -lE {shlex.quote(pattern)} {shlex.quote(conf_dir)}/*.conf 2>/dev/null || true"
    )
    found = [p.strip() for p in remote.run(cmd, "Looking for the domain in nginx configs").splitlines()]
    return [p for p in found if p and p not in own]


def _set_base_url(host: str, user: str, ssh_key_path: str, company: str, url: str) -> None:
    db_ssh = create_ssh_connection(host, user, ssh_key_path)
    try:
        set_and_freeze_base_url(db_ssh, dbname=company, full_url=url)
    finally:
        db_ssh.close()


def _result(ok: bool, operation: str, domain: str, start: float, error: str = "", steps=None) -> Dict[str, Any]:
    res = {
        "status": "success" if ok else "error",
        "component": "nginx",
        "operation": operation,
        "dns": domain,
        "steps": steps or [],
        "duration": time.time() - start,
    }
    if not ok:
        res["error"] = error
    return res


# ------------------------------------------------------------------
#  Public entry points
# ------------------------------------------------------------------
def setup_custom_domain(
    company: str, custom_domain: str, host: str, user: str, ssh_key_path: str
) -> Dict[str, Any]:
    """Serve ``custom_domain`` for workspace ``company`` (see module docstring)."""
    start = time.time()
    steps: List[str] = []
    remote = None
    try:
        company = validate_company(company)
        domain = validate_domain(custom_domain)
        p = _paths(company, domain)
        if domain == p["workspace_host"] or domain.endswith("." + str(app_config.base_domain)):
            raise CustomDomainError(f"{domain} is one of our own addresses")
        https = app_config.custom_domain_https
        webroot = app_config.certbot_webroot

        remote = _Remote(str(app_config.nginx_host), user, ssh_key_path)
        workspace_conf = remote.read(p["workspace_conf"])
        if workspace_conf is None:
            raise CustomDomainError(f"Workspace nginx config not found: {p['workspace_conf']}")
        others = _other_configs_serving(remote, p["conf_dir"], domain, [p["domain_conf"]])
        if others:
            raise CustomDomainError(
                f"{domain} is already configured in {', '.join(others)}; remove that first"
            )

        backup = None
        if remote.exists(p["domain_conf"]):
            backup = p["domain_conf"] + ".pilot-backup"
            remote.move(p["domain_conf"], backup)
            steps.append("backed up existing config")
        try:
            cert_dir = None
            if https:
                remote.write(p["domain_conf"], acme_only_conf(domain, webroot))
                remote.test_and_reload()
                steps.append("temporary challenge config live")
                email = app_config.certbot_email
                cmd = (
                    f"{app_config.certbot_command} certonly --webroot"
                    f" -w {shlex.quote(webroot)} -d {shlex.quote(domain)}"
                    f" --cert-name {shlex.quote(domain)}"
                    " --non-interactive --agree-tos --keep-until-expiring "
                    + (f"-m {shlex.quote(email)}" if email else "--register-unsafely-without-email")
                )
                remote.run(cmd, "Getting the HTTPS certificate (certbot)", timeout=300)
                cert_dir = os.path.join(app_config.letsencrypt_live_dir, domain)
                steps.append("certificate ready")

            remote.write(
                p["domain_conf"],
                build_domain_conf(workspace_conf, p["workspace_host"], domain, company, cert_dir, webroot),
            )
            remote.test_and_reload()
            steps.append("domain config live")
        except Exception:
            # put back what was there before
            try:
                if backup:
                    remote.move(backup, p["domain_conf"])
                else:
                    remote.remove(p["domain_conf"])
                remote.test_and_reload()
            except Exception as rb_exc:
                _logger.critical("Rollback for %s failed: %s", domain, rb_exc)
            raise
        if backup:
            remote.remove(backup)

        scheme = "https" if https else str(app_config.url_base_scheme or "http")
        _set_base_url(host, user, ssh_key_path, company, f"{scheme}://{domain}")
        steps.append("web.base.url set")
        _logger.info("Custom domain %s is live for %s", domain, company)
        return _result(True, "dns-setup", domain, start, steps=steps)
    except Exception as exc:
        _logger.error("Custom domain setup %s for %s failed: %s", custom_domain, company, exc, exc_info=True)
        return _result(False, "dns-setup", custom_domain, start, str(exc), steps)
    finally:
        if remote:
            remote.close()


def remove_custom_domain(
    company: str, custom_domain: str, host: str, user: str, ssh_key_path: str
) -> Dict[str, Any]:
    """Stop serving ``custom_domain``; the workspace stays on its subdomain."""
    start = time.time()
    steps: List[str] = []
    remote = None
    try:
        company = validate_company(company)
        domain = validate_domain(custom_domain)
        p = _paths(company, domain)
        remote = _Remote(str(app_config.nginx_host), user, ssh_key_path)

        moved = []
        for path in (p["domain_conf"], p["legacy_conf"]):
            if path != p["workspace_conf"] and remote.exists(path):
                remote.move(path, path + ".pilot-removed")
                moved.append(path)
        if moved:
            try:
                remote.test_and_reload()
            except Exception:
                for path in moved:
                    remote.move(path + ".pilot-removed", path)
                remote.test_and_reload()
                raise
            for path in moved:
                remote.remove(path + ".pilot-removed")
            steps.append("config removed: " + ", ".join(moved))
        else:
            steps.append("no config found (already removed)")

        if app_config.custom_domain_https:
            code, out, err = execute_ssh_command(
                remote.ssh,
                f"{app_config.certbot_command} delete --cert-name {shlex.quote(domain)} --non-interactive",
                timeout=120,
            )
            if code == 0:
                steps.append("certificate deleted")
            else:
                # no certificate for it, or certbot not usable: the domain is off either way
                _logger.warning("certbot delete %s: %s", domain, (err or out).strip()[-300:])
                steps.append("certificate not deleted")

        url = f"{app_config.url_base_scheme or 'http'}://{p['workspace_host']}"
        _set_base_url(host, user, ssh_key_path, company, url)
        steps.append("web.base.url back to subdomain")
        return _result(True, "dns-remove", domain, start, steps=steps)
    except Exception as exc:
        _logger.error("Custom domain removal %s for %s failed: %s", custom_domain, company, exc, exc_info=True)
        return _result(False, "dns-remove", custom_domain, start, str(exc), steps)
    finally:
        if remote:
            remote.close()
