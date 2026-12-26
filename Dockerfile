# syntax=docker/dockerfile:1
# One image for every service and command line tool. Compose chooses the command.
# Debian, not Alpine: @confluentinc/kafka-javascript downloads a binary built for glibc.
FROM node:24-bookworm-slim
WORKDIR /app
ENV NPM_CONFIG_UPDATE_NOTIFIER=false

# npm ci links the workspaces into node_modules, so their manifests must be here first. The links
# matter: Node refuses to strip types from files that really are inside node_modules.
COPY package.json package-lock.json ./
COPY --parents packages/*/package.json services/*/package.json tools/*/package.json ./
RUN npm ci --omit=dev --no-audit --no-fund

COPY db ./db
COPY packages ./packages
COPY services ./services
COPY tools ./tools
USER node
