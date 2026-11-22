# Prep404 Real-Time 1v1 Battle & Leaderboard Service (`prep404-battle-service`)

Standalone Prep404 microservice running on port `4043` behind `prep404-gateway` (`:4040`).

## Local Development
```bash
cp .env.example .env
npm install
npm run dev
```

## Production Build & Docker
```bash
npm run build
docker build -t prep404-battle-service:latest .
```

## Health Check
`GET http://localhost:4043/health`
