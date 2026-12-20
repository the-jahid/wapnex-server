# Wapnex Backend

NestJS API for Wapnex: WhatsApp connections (Baileys), AI chat agents, knowledge bases, conversations and follow-ups. Data is stored in PostgreSQL through Prisma.

## Setup

```bash
npm install          # also runs prisma generate
cp .env.example .env # then fill in the values
```

## Run

```bash
npm run start:dev    # watch mode
npm run build && npm run start:prod
```

Database migrations run automatically when the server starts (`src/migrate.ts`).

## Test

```bash
npm test
npm run test:e2e
```

## Deploy

`render.yaml` is the Render blueprint. Set the service's Root Directory to `wapnex-backend`.
