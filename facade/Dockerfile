FROM docker.io/library/node@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS node
FROM docker.io/library/python@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2

WORKDIR /app
COPY --from=node --chmod=0755 /usr/local/bin/node /usr/local/bin/node
COPY --chmod=0444 requirements.lock .
RUN python -m pip install --no-cache-dir -r requirements.lock && python -m pip check
COPY --chmod=0444 *.py *.mjs core.sha256 ./
ARG VCS_REF
LABEL org.opencontainers.image.source="https://github.com/openkubes/ok-ai" \
      org.opencontainers.image.revision=$VCS_REF
ENV PYTHONDONTWRITEBYTECODE=1
USER 1000:1000
EXPOSE 8080
CMD ["python", "-m", "installation"]
