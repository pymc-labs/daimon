# Daimon's image with the made-up notes add-on installed, as an operator installs an add-on:
# FROM the product's image, which carries none. The demo stack (compose.demo.yml) builds it
# FROM the image it has just built, passed as the build context `base`. By hand, name an image:
#   docker build --build-arg BASE=<daimon image> -t daimon-notes addons/notes
ARG BASE=base
FROM ${BASE}
COPY --chown=daimon:daimon . /tmp/addon-notes
RUN uv pip install --python /app/.venv/bin/python --no-cache /tmp/addon-notes \
    && rm -rf /tmp/addon-notes
