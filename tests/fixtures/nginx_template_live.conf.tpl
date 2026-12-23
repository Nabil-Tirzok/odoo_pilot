upstream odoo_backend_${COMPANY_NAME} {
    server ${UPSTREAM_HOST}:8059;
}

upstream odoo_chat_${COMPANY_NAME} {
    server ${UPSTREAM_HOST}:8062;
}

server {
    if ($host = ${COMPANY_NAME}.${URL_BASE_PATH}) {
        return 301 https://$host$request_uri;
    }


    listen 80;
    server_name ${COMPANY_NAME}.${URL_BASE_PATH};
    return 404;
}

server {
    listen 443 ssl;
    server_name ${COMPANY_NAME}.${URL_BASE_PATH};
    ssl_certificate /etc/letsencrypt/live/brilliantrocket.cloud/fullchain.pem; # managed by Certbot
    ssl_certificate_key /etc/letsencrypt/live/brilliantrocket.cloud/privkey.pem; # managed by Certbot
    include /etc/letsencrypt/options-ssl-nginx.conf; # managed by Certbot
    ssl_dhparam /etc/letsencrypt/ssl-dhparams.pem; # managed by Certbot
    client_max_body_size 2560m;
    client_body_buffer_size 128k;

    # TZK pause guard: paused/terminated workspaces show the pause page (503)
    include /etc/nginx/snippets/tzk-guard.conf;

    access_log /var/log/nginx/${COMPANY_NAME}_access.log;
    error_log /var/log/nginx/${COMPANY_NAME}_error.log;

    # Security headers
    add_header Strict-Transport-Security "max-age=31536000; includeSubDomains; preload" always;

    # Timeouts & buffers
    proxy_connect_timeout   90;
    proxy_send_timeout      90;
    proxy_read_timeout      90;
    proxy_buffers           32 4k;

    # Gzip compression
    gzip on;
    gzip_static       on;
    gzip_buffers      16 8k;
    gzip_comp_level   5;
    gzip_http_version 1.0;
    gzip_min_length   256;
    gzip_types        text/plain text/xml text/css image/x-icon image/bmp image/png image/gif image/jpeg image/jpg application/xhtml+xml application/xml application/json application/x-javascript text/javascript application/javascript;
    gzip_vary         on;
    gzip_proxied any;

    # Block direct access to Odoo database manager
    location ~ ^/web/database {
        deny all;
        return 403;
    }

    # Main Odoo backend
    location / {
        proxy_pass http://odoo_backend_${COMPANY_NAME};
        proxy_set_header X-TZK-DB ${COMPANY_NAME};
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        proxy_connect_timeout 300s;
        proxy_read_timeout 300s;
        proxy_send_timeout 300s;
        send_timeout 300s;
    }

    # Longpolling / chat
    location /longpolling {
        proxy_pass http://odoo_chat_${COMPANY_NAME};
        proxy_set_header X-TZK-DB ${COMPANY_NAME};
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        proxy_connect_timeout 300s;
        proxy_read_timeout 300s;
        proxy_send_timeout 300s;
        send_timeout 300s;
    }
}
