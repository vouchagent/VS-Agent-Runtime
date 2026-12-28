# Your handlers on top of the runtime image.
#
#   docker build -t my-app:1 deploy/example-app
#
# Pin BASE to a released version in real use.
ARG BASE=ghcr.io/vouchagent/vs-agent-runtime:latest
FROM ${BASE}

# If your handlers need other packages, install them as root, then drop back:
#
#   USER root
#   COPY requirements.txt /tmp/requirements.txt
#   RUN pip install --no-cache-dir -r /tmp/requirements.txt
#   USER 10001:10001

COPY app.py /app/app.py

# The entrypoint is `vsrt`. The command is set by whoever runs the image, e.g.
#   serve app:rt --host 0.0.0.0 --port 8080
#   worker app:rt
