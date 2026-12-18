FROM python:3.11-slim
COPY . /opt/streampilot-fixture-wheels
ENV PIP_NO_INDEX=1 PIP_FIND_LINKS=/opt/streampilot-fixture-wheels PIP_DISABLE_PIP_VERSION_CHECK=1
