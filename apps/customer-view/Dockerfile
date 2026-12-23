# ---- build stage ----
FROM node:22-alpine@sha256:83d923b3c7447fd998cbada9d918d67f64efc7375a104f4ce681f0e8cd496400 AS build
WORKDIR /app

# Manifests first: the `npm ci` layer (including the native Confluent
# binding download) is cached until a manifest, the lockfile, or a patch
# changes — patches/ must be copied before `npm ci`: the root
# devDependency installs the patched node-pre-gyp from patches/node-pre-gyp
# not invalidated by every .ts edit.
COPY package.json package-lock.json ./
COPY tsconfig.base.json ./
COPY packages/broker/package.json packages/broker/
COPY packages/domain/package.json packages/domain/
COPY packages/infra/package.json packages/infra/
COPY apps/producer/package.json apps/producer/
COPY apps/consumer/package.json apps/consumer/
COPY apps/web/package.json apps/web/
COPY apps/customer-view/package.json apps/customer-view/
COPY patches ./patches

RUN npm ci

# Sources only after dependencies are installed.
COPY packages ./packages
COPY apps ./apps

# Build workspace packages (root tsconfig + per-package tsconfig).
RUN npm run build --workspaces --if-present

# Drop devDependencies so the runtime image carries only production code.
RUN npm prune --omit=dev

# ---- runtime stage ----
FROM node:22-alpine@sha256:83d923b3c7447fd998cbada9d918d67f64efc7375a104f4ce681f0e8cd496400 AS runtime
WORKDIR /app

ENV NODE_ENV=production
ENV SERVICE_NAME=customer-view
ENV CUSTOMER_VIEW_PORT=3001

RUN addgroup -S appuser && adduser -S appuser -G appuser

# Only production artifacts enter the runtime image: pruned node_modules,
# each package's manifest + compiled dist, and this app's manifest + dist
# (no src/, test/, or tsconfig files).
COPY --from=build --chown=appuser:appuser /app/package.json ./package.json
COPY --from=build --chown=appuser:appuser /app/node_modules ./node_modules
COPY --from=build --chown=appuser:appuser /app/packages/broker/package.json ./packages/broker/
COPY --from=build --chown=appuser:appuser /app/packages/broker/dist ./packages/broker/dist
COPY --from=build --chown=appuser:appuser /app/packages/domain/package.json ./packages/domain/
COPY --from=build --chown=appuser:appuser /app/packages/domain/dist ./packages/domain/dist
COPY --from=build --chown=appuser:appuser /app/packages/infra/package.json ./packages/infra/
COPY --from=build --chown=appuser:appuser /app/packages/infra/dist ./packages/infra/dist
COPY --from=build --chown=appuser:appuser /app/apps/customer-view/package.json ./apps/customer-view/
COPY --from=build --chown=appuser:appuser /app/apps/customer-view/dist ./apps/customer-view/dist

USER appuser

EXPOSE 3001

HEALTHCHECK --interval=30s --timeout=5s --retries=3 CMD wget -qO- http://localhost:${CUSTOMER_VIEW_PORT}/health || exit 1

CMD ["node", "apps/customer-view/dist/main.js"]
