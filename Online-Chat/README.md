# VIBE

VIBE is a responsive English-language social app with a Node.js API, SQLite persistence, and Socket.IO messaging.

## Run locally

Requirements: Node.js 22.13 or newer.

```powershell
cd Online-Chat
npm install
npm start
```

Open [http://localhost:3000](http://localhost:3000). The database starts without sample users, posts, stories, or communities; only people who register appear in the network. Registration creates the account but does not sign the person in. They must use the Log in form, and reloading the site returns to the Log in screen.

The SQLite database is created as `vibe.sqlite` beside the server and is ignored by Git. Set `PORT` or `VIBE_DB_PATH` to change the listener port or database location. In production, set `NODE_ENV=production` and serve the app over HTTPS so the session cookie is marked `Secure`.

## Deploy the live app

GitHub Pages can display the interface but cannot run the Node.js API, SQLite database, or live chat server. For working registration and login, deploy the whole app to a Node.js host such as Railway and use its service URL:

1. Create a Railway project from this GitHub repository.
2. In the service settings, set the root directory to `/Online-Chat`.
3. Add a persistent volume to the service and mount it at `/data`. The server uses Railway's `RAILWAY_VOLUME_MOUNT_PATH` automatically, so accounts and posts persist across deployments.
4. Set `NODE_ENV` to `production`.
5. In **Settings → Networking → Public Networking**, generate a domain and open that URL. Railway provides `PORT`; the server binds to it and exposes `/api/health` for health checks.

See Railway's guides for [monorepos](https://docs.railway.com/deployments/monorepo), [volumes](https://docs.railway.com/volumes), and [public networking](https://docs.railway.com/networking/public-networking). Check Railway's current plan and usage limits before deploying. The GitHub Pages URL remains a static preview until its root redirect is updated to the generated Railway domain.

## Connected features

- Account registration, sign-in, sign-out, and profile updates. Passwords are hashed; sessions use an `HttpOnly`, `SameSite=Strict` cookie.
- Persistent feed posts, likes, comments, search, follow relationships, friend requests and accepted friends, 24-hour text stories, communities, and notifications.
- Private and group conversation APIs, persistent message history, and Socket.IO live message/notification events.
- Same-origin checks, bounded request bodies, basic authentication rate limiting, and prepared SQL statements.

## API overview

- `POST /api/auth/register`, `POST /api/auth/login`, `POST /api/auth/logout`
- `GET/PATCH /api/me`
- `GET /api/feed`, `POST /api/posts`, `POST /api/posts/:id/like`, `GET/POST /api/posts/:id/comments`
- `GET/POST /api/stories`
- `GET /api/users?q=...`, `POST /api/users/:id/follow`
- `GET /api/friends`, `GET/POST /api/friend-requests`, `POST /api/friend-requests/:id/accept`, `POST /api/friend-requests/:id/decline`
- `GET/POST /api/communities`, `POST /api/communities/:id/join`
- `GET /api/notifications`, `POST /api/notifications/read`
- `GET/POST /api/conversations`, `GET/POST /api/conversations/:id/messages`
- `GET /api/health`

The Reels and Calls screens are intentionally not enabled yet. Reels need video upload/storage and delivery; reliable audio/video calling needs WebRTC signaling plus deployed STUN/TURN infrastructure. Photo/file uploads, message attachments, end-to-end encryption, account deletion, blocking/reporting, and advanced privacy or age controls also require further implementation before production use.
