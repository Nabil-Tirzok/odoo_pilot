"""Tests for the custom domain config builder and the dns-setup / dns-remove flow.

The SSH side is replaced by a fake nginx host (a dict of files and a command log),
so these run without a server. Fixtures: the nginx template as used on live
(nginx_template_live.conf.tpl, with HTTPS and the pause guard) and the one in
oneclick_scripts (plain http).
"""

import os
import re
from pathlib import Path
from string import Template

import pytest

from app.config import config as app_config
from app.provision_policy.baremetal_provisioning import custom_domain as cd
from app.schemas import DnsSetupPayload

FIXTURES = Path(__file__).parent / "fixtures"
BASE = "brilliantrocket.cloud"
COMPANY = "test-one"
HOST = f"{COMPANY}.{BASE}"
DOMAIN = "erp.theirshop.com"
CERTS = "/etc/letsencrypt/live/" + DOMAIN
WEBROOT = "/var/www/letsencrypt"


def render(name: str) -> str:
    """The workspace config pilot's create step writes (envsubst of the template)."""
    text = (FIXTURES / name).read_text()
    return Template(text).safe_substitute(
        COMPANY_NAME=COMPANY, URL_BASE_PATH=BASE, SERVER_NAME=HOST,
        UPSTREAM_HOST="10.0.0.5", X_TZK_DB_HEADER="",
    )


# ------------------------------------------------------------------
#  Validation
# ------------------------------------------------------------------
@pytest.mark.parametrize("value", ["erp.theirshop.com", "ERP.TheirShop.com.", "a-b.c.example.co.uk", "shop.com"])
def test_valid_domains(value):
    assert cd.validate_domain(value) == value.lower().rstrip(".")


@pytest.mark.parametrize("value", [
    "", "localhost", "-bad.com", "bad-.com", "a..com", "shop.c0m", "x.com; rm -rf /",
    "x.com$(id)", "x .com", "shop.com/path", "http://shop.com", "*.shop.com", "a" * 64 + ".com",
])
def test_invalid_domains(value):
    with pytest.raises(cd.CustomDomainError):
        cd.validate_domain(value)


def test_payload_rejects_bad_domain():
    with pytest.raises(ValueError):
        DnsSetupPayload(company_name=COMPANY, custom_domain="x.com;reboot",
                        callback_url="http://p/cb", provision_type="bare-metal")
    p = DnsSetupPayload(company_name=COMPANY, custom_domain="ERP.Shop.com",
                        callback_url="http://p/cb", provision_type="bare-metal")
    assert p.custom_domain == "erp.shop.com"


# ------------------------------------------------------------------
#  Config builder
# ------------------------------------------------------------------
def test_live_template_https():
    src = render("nginx_template_live.conf.tpl")
    out = cd.build_domain_conf(src, HOST, DOMAIN, COMPANY, CERTS, WEBROOT)

    assert HOST not in out.split("\n", 2)[2]           # only in the header comment
    assert out.count(f"server_name {DOMAIN};") == 2      # port 80 and 443 blocks
    assert f"if ($host = {DOMAIN})" in out               # http -> https redirect kept
    # own upstream names, and proxy_pass uses them
    assert "upstream odoo_backend_test-one_erp_theirshop_com {" in out
    assert "proxy_pass http://odoo_backend_test-one_erp_theirshop_com;" in out
    assert "proxy_pass http://odoo_chat_test-one_erp_theirshop_com;" in out
    assert not re.search(r"odoo_backend_test-one[;\s{]", out)
    # same database, same backend, pause guard kept
    assert out.count(f"proxy_set_header X-TZK-DB {COMPANY};") == 2
    assert "server 10.0.0.5:8059;" in out
    assert "include /etc/nginx/snippets/tzk-guard.conf;" in out
    # the domain's own certificate, the wildcard one gone
    assert f"ssl_certificate {CERTS}/fullchain.pem;" in out
    assert f"ssl_certificate_key {CERTS}/privkey.pem;" in out
    assert "live/brilliantrocket.cloud" not in out
    # challenge location in both server blocks, for renewals
    assert out.count("location ^~ /.well-known/acme-challenge/") == 2
    assert _balanced(out)


def test_repo_template_plain_http_gets_https():
    src = render("nginx_template_repo.conf.tpl")
    out = cd.build_domain_conf(src, HOST, DOMAIN, COMPANY, CERTS, WEBROOT)
    assert "listen 443 ssl;" in out
    assert f"ssl_certificate {CERTS}/fullchain.pem;" in out
    assert "#ssl_certificate /etc/letsencrypt/live/oneclick" in out   # comments untouched
    assert out.count("location ^~ /.well-known/acme-challenge/") == 1
    assert _balanced(out)


def test_https_off_leaves_certificates_alone():
    src = render("nginx_template_live.conf.tpl")
    out = cd.build_domain_conf(src, HOST, DOMAIN, COMPANY, None, WEBROOT)
    assert "live/brilliantrocket.cloud/fullchain.pem" in out
    assert f"server_name {DOMAIN};" in out


def test_config_without_workspace_host_is_refused():
    with pytest.raises(cd.CustomDomainError):
        cd.build_domain_conf("server { server_name other.host; }", HOST, DOMAIN, COMPANY, None, WEBROOT)


def test_longer_names_are_not_touched():
    src = (f"upstream odoo_backend_{COMPANY} {{ server 1.2.3.4:8069; }}\n"
           f"upstream odoo_backend_{COMPANY}-2 {{ server 1.2.3.5:8069; }}\n"
           f"server {{ server_name {HOST} x.{HOST}; }}\n")
    out = cd.build_domain_conf(src, HOST, DOMAIN, COMPANY, None, WEBROOT)
    # each upstream renamed as a whole: "-2" stays attached to its own name
    assert f"upstream odoo_backend_{COMPANY}_erp_theirshop_com {{" in out
    assert f"upstream odoo_backend_{COMPANY}-2_erp_theirshop_com {{" in out
    assert f"server_name {DOMAIN} x.{HOST};" in out


def test_acme_only_conf():
    out = cd.acme_only_conf(DOMAIN, WEBROOT)
    assert "listen 80;" in out and f"server_name {DOMAIN};" in out and f"root {WEBROOT};" in out
    assert _balanced(out)


def _balanced(text):
    depth = 0
    for line in text.splitlines():
        line = line.split("#", 1)[0]
        depth += line.count("{") - line.count("}")
        if depth < 0:
            return False
    return depth == 0


# ------------------------------------------------------------------
#  Flow against a fake nginx host
# ------------------------------------------------------------------
class FakeHost:
    """Files and commands of the nginx host; ``fail`` makes matching commands fail."""

    def __init__(self, files, fail=()):
        self.files = dict(files)
        self.log = []
        self.fail = list(fail)
        self.base_urls = []


@pytest.fixture
def fake(monkeypatch):
    conf_dir = "/etc/nginx/conf.d"
    monkeypatch.setattr(app_config, "nginx_host", "nginx.test")
    monkeypatch.setattr(app_config, "nginx_conf_folder", conf_dir)
    monkeypatch.setattr(app_config, "base_domain", BASE)
    monkeypatch.setattr(app_config, "url_base_scheme", "https")
    monkeypatch.setattr(app_config, "custom_domain_https", True)
    monkeypatch.setattr(app_config, "certbot_command", "sudo certbot")
    monkeypatch.setattr(app_config, "certbot_email", "")
    monkeypatch.setattr(app_config, "nginx_test_command", "nginx -t")
    monkeypatch.setattr(app_config, "nginx_reload_command", "sudo systemctl reload nginx")
    host = FakeHost({f"{conf_dir}/{HOST}.conf": render("nginx_template_live.conf.tpl")})

    class Remote(cd._Remote):
        def __init__(self, *a):
            self.ssh = None
            self._sftp = None

        def run(self, cmd, what, timeout=60):
            host.log.append(cmd)
            if any(f in cmd for f in host.fail):
                raise cd.CustomDomainError(f"{what} failed: simulated")
            if cmd.startswith("mv -f"):
                src, dst = [a.strip("'") for a in cmd.split()[2:4]]
                host.files[dst] = host.files.pop(src)
            elif cmd.startswith("rm -f"):
                host.files.pop(cmd.split()[2].strip("'"), None)
            elif cmd.startswith("grep -lE"):
                dom = re.search(r"\[\[:space:\]\](.+?)\(", cmd).group(1).replace("\\.", ".")
                return "\n".join(p for p, t in host.files.items()
                                 if re.search(r"server_name[^;]*\s" + re.escape(dom) + r"[\s;]", t))
            return ""

        def exists(self, path):
            return path in host.files

        def read(self, path):
            return host.files.get(path)

        def write(self, path, text):
            host.log.append(f"write {path}")
            host.files[path] = text

        def close(self):
            pass

    monkeypatch.setattr(cd, "_Remote", Remote)
    monkeypatch.setattr(cd, "_set_base_url", lambda h, u, k, c, url: host.base_urls.append((c, url)))
    monkeypatch.setattr(cd, "execute_ssh_command", lambda ssh, cmd, timeout=60: (host.log.append(cmd) or (0, "", "")))
    return host


def test_setup_success(fake):
    res = cd.setup_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "success", res
    conf = fake.files[f"/etc/nginx/conf.d/{DOMAIN}.conf"]
    assert f"ssl_certificate {CERTS}/fullchain.pem;" in conf
    assert f"/etc/nginx/conf.d/{HOST}.conf" in fake.files          # subdomain untouched
    certbot = [c for c in fake.log if "certbot certonly" in c][0]
    assert f"-d {DOMAIN}" in certbot and f"-w {WEBROOT}" in certbot
    # challenge config live before certbot, final config after
    order = [c for c in fake.log if c.startswith("write") or "certbot" in c]
    assert order[0].startswith("write") and "certbot" in order[1] and order[2].startswith("write")
    assert fake.base_urls == [(COMPANY, f"https://{DOMAIN}")]


def test_setup_certbot_failure_rolls_back(fake):
    fake.fail.append("certbot certonly")
    res = cd.setup_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "error"
    assert "certbot" in res["error"]
    assert f"/etc/nginx/conf.d/{DOMAIN}.conf" not in fake.files
    assert fake.log[-1] == "sudo systemctl reload nginx"
    assert fake.base_urls == []


def test_setup_nginx_test_failure_restores_previous_config(fake):
    path = f"/etc/nginx/conf.d/{DOMAIN}.conf"
    fake.files[path] = "previous working config server_name x;"
    calls = {"n": 0}
    orig = cd._Remote.test_and_reload

    def flaky(self):
        calls["n"] += 1
        if calls["n"] == 2:            # the final config does not pass nginx -t
            raise cd.CustomDomainError("nginx config test failed: simulated")
        return orig(self)

    cd._Remote.test_and_reload = flaky
    try:
        res = cd.setup_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    finally:
        cd._Remote.test_and_reload = orig
    assert res["status"] == "error"
    assert fake.files[path] == "previous working config server_name x;"
    assert path + ".pilot-backup" not in fake.files


def test_setup_refuses_domain_served_elsewhere(fake):
    fake.files[f"/etc/nginx/conf.d/tzk-dom-{DOMAIN}.conf"] = f"server {{ server_name {DOMAIN}; }}"
    res = cd.setup_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "error" and "already configured" in res["error"]


def test_setup_refuses_own_addresses(fake):
    res = cd.setup_custom_domain(COMPANY, f"other.{BASE}", "10.0.0.5", "pilot", "/key")
    assert res["status"] == "error" and "our own" in res["error"]


def test_setup_missing_workspace_config(fake):
    res = cd.setup_custom_domain("nobody", DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "error" and "not found" in res["error"]


def test_remove(fake):
    cd.setup_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    fake.base_urls.clear()
    res = cd.remove_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "success", res
    assert f"/etc/nginx/conf.d/{DOMAIN}.conf" not in fake.files
    assert f"/etc/nginx/conf.d/{HOST}.conf" in fake.files
    assert any(c.startswith(f"sudo certbot delete --cert-name {DOMAIN}") for c in fake.log)
    assert fake.base_urls == [(COMPANY, f"https://{HOST}")]


def test_remove_legacy_domain_auto_config(fake):
    legacy = f"/etc/nginx/conf.d/tzk-dom-{DOMAIN}.conf"
    fake.files[legacy] = f"server {{ server_name {DOMAIN}; }}"
    res = cd.remove_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "success"
    assert legacy not in fake.files


def test_remove_restores_when_nginx_test_fails(fake):
    path = f"/etc/nginx/conf.d/{DOMAIN}.conf"
    fake.files[path] = "conf"
    fake.fail.append("nginx -t")
    res = cd.remove_custom_domain(COMPANY, DOMAIN, "10.0.0.5", "pilot", "/key")
    assert res["status"] == "error"
    assert fake.files[path] == "conf"


# ------------------------------------------------------------------
#  Strategy wiring
# ------------------------------------------------------------------
def test_bare_metal_strategy_calls_domain_ops(monkeypatch):
    from app.provision_policy import bare_metal_strategy as bms

    calls = []
    monkeypatch.setattr(bms.domain_ops, "setup_custom_domain", lambda **kw: calls.append(("setup", kw)) or {"status": "success"})
    monkeypatch.setattr(bms.domain_ops, "remove_custom_domain", lambda **kw: calls.append(("remove", kw)) or {"status": "success"})
    strategy = bms.BareMetalStrategy(host="10.0.0.5")
    assert strategy.set_custom_dns(company=COMPANY, custom_domain=DOMAIN)["status"] == "success"
    assert strategy.remove_custom_dns(company=COMPANY, custom_domain=DOMAIN)["status"] == "success"
    assert [c[0] for c in calls] == ["setup", "remove"]
    assert calls[0][1]["custom_domain"] == DOMAIN and calls[0][1]["host"] == "10.0.0.5"
