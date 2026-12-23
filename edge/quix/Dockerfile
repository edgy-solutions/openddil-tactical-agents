# The Quix Streams host for declared algorithm units (edge/quix_edge.py).
# Build context is the repository root, as for edge/faust/Dockerfile.

# Stage 1: Builder
FROM python:3.11-slim AS builder

# Install system build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ make librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

# Install uv and create virtual environment
RUN pip install --no-cache-dir uv && \
    uv venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Install Python dependencies into a dedicated virtual environment
WORKDIR /app
COPY pyproject.toml .
RUN uv pip compile pyproject.toml --extra quix -o requirements.txt && \
    uv pip install --no-cache -r requirements.txt

# Stage 2: Debug
# For development and troubleshooting only; must not be deployed to production.
FROM python:3.11-slim AS debug
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
WORKDIR /app
COPY . /app/
ENV PYTHONPATH="/app/edge"
CMD ["python", "edge/quix_edge.py"]

# Stage 3: Production
FROM builder AS builder-production
RUN rm /opt/venv/bin/python && ln -s /usr/bin/python3 /opt/venv/bin/python

# Stage 4: Production
FROM gcr.io/distroless/python3-debian12 AS production

# Copy only the virtual environment (/opt/venv) from the Builder stage
COPY --from=builder-production /opt/venv /opt/venv

# The host, the runtime it loads units with, and the two event builders the
# runtime imports. Units themselves (ALGORITHMS_DIR) and the generated
# openddil.* protobuf bindings are supplied at runtime, as for the faust-edge image.
WORKDIR /app
COPY edge/quix_edge.py edge/element_band_event.py edge/posture_event.py /app/
COPY edge/algorithm_runtime /app/algorithm_runtime

# Run as a non-root user
USER nonroot:nonroot
ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH="/app"

ENTRYPOINT ["/opt/venv/bin/python", "/app/quix_edge.py"]
