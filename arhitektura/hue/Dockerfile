FROM gethue/hue:20260611-140101

# Konfiguracija se kopira u sliku (bind mount ima problema sa pravima pristupa).
COPY ./config/ /usr/share/hue/desktop/conf/

# Slika ima svoj javno poznat ključ za sesije, koji bi pregazio naš (HUE_SECRET_KEY iz .env).
USER root
RUN sed -i '/^secret_key=/d' /usr/share/hue/desktop/conf/z-hue-overrides.ini
USER hue
