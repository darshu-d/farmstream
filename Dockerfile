# One image for every Python service; the command picks the role
# (simulator, bridge, processor, api). The dashboard is built and served by the API.

FROM node:22-alpine AS dashboard
WORKDIR /dashboard
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/ ./
RUN npm run build

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY --from=dashboard /dashboard/dist ./src/farmstream/static
RUN pip install . && useradd --uid 10001 --no-create-home farmstream
USER 10001
EXPOSE 8000 9100
CMD ["uvicorn", "farmstream.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
