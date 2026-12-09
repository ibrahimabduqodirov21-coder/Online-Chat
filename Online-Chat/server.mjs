import { createServer } from "node:http";
import { createReadStream, existsSync } from "node:fs";
import { createHash, randomBytes, scrypt as scryptCallback, timingSafeEqual } from "node:crypto";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Server as SocketServer } from "socket.io";

const scrypt = promisify(scryptCallback);
const root = path.dirname(fileURLToPath(import.meta.url));
const port = Number(process.env.PORT || 3000);
const dbDirectory = process.env.RAILWAY_VOLUME_MOUNT_PATH;
const dbPath = process.env.VIBE_DB_PATH || path.join(dbDirectory || root, "vibe.sqlite");
const db = new DatabaseSync(dbPath);
const httpServer = createServer(handleRequest);
const io = new SocketServer(httpServer, { serveClient: true });

db.exec(`
  PRAGMA foreign_keys = ON;
  CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    username TEXT NOT NULL UNIQUE COLLATE NOCASE,
    email TEXT NOT NULL UNIQUE COLLATE NOCASE,
    password_hash TEXT NOT NULL,
    bio TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
  CREATE TABLE IF NOT EXISTS sessions (
    token_hash TEXT PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    expires_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS posts (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    image_url TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
  CREATE TABLE IF NOT EXISTS likes (
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, post_id)
  );
  CREATE TABLE IF NOT EXISTS comments (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
  CREATE TABLE IF NOT EXISTS follows (
    follower_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    followed_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (follower_id, followed_id),
    CHECK (follower_id != followed_id)
  );
  CREATE TABLE IF NOT EXISTS friend_requests (
    id INTEGER PRIMARY KEY,
    requester_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    addressee_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'accepted', 'declined')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (requester_id, addressee_id),
    CHECK (requester_id != addressee_id)
  );
  CREATE TABLE IF NOT EXISTS stories (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    content TEXT NOT NULL DEFAULT '',
    image_url TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS communities (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL,
    topic TEXT NOT NULL,
    emoji TEXT NOT NULL DEFAULT '💬',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
  CREATE TABLE IF NOT EXISTS memberships (
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    community_id INTEGER NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, community_id)
  );
  CREATE TABLE IF NOT EXISTS conversations (
    id INTEGER PRIMARY KEY,
    is_group INTEGER NOT NULL DEFAULT 0,
    title TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
  CREATE TABLE IF NOT EXISTS conversation_members (
    conversation_id INTEGER NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    PRIMARY KEY (conversation_id, user_id)
  );
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    sender_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    read_at TEXT
  );
  CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    actor_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
    type TEXT NOT NULL,
    entity_id INTEGER,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    read_at TEXT
  );
  CREATE INDEX IF NOT EXISTS posts_created_idx ON posts(created_at DESC);
  CREATE INDEX IF NOT EXISTS messages_conversation_idx ON messages(conversation_id, created_at);
  CREATE INDEX IF NOT EXISTS notifications_user_idx ON notifications(user_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS friend_requests_incoming_idx ON friend_requests(addressee_id, status, created_at DESC);
`);

db.prepare(`
  DELETE FROM users
  WHERE password_hash = 'demo-account'
    AND email IN (
      'sitora@example.test', 'farid@example.test', 'zarina@example.test',
      'rustam@example.test', 'munira@example.test', 'daler@example.test'
    )
`).run();

const statements = {
  userByUsername: db.prepare("SELECT id, name, username, email, bio, created_at FROM users WHERE username = ?"),
  userByEmail: db.prepare("SELECT id, name, username, email, password_hash, bio, created_at FROM users WHERE email = ?"),
  userById: db.prepare("SELECT id, name, username, email, bio, created_at FROM users WHERE id = ?"),
  sessionInsert: db.prepare("INSERT INTO sessions (token_hash, user_id, expires_at) VALUES (?, ?, ?)"),
  sessionUser: db.prepare(`
    SELECT users.id, users.name, users.username, users.email, users.bio
    FROM sessions JOIN users ON users.id = sessions.user_id
    WHERE sessions.token_hash = ? AND sessions.expires_at > ?
  `),
  feed: db.prepare(`
    SELECT posts.id, posts.content, posts.image_url, posts.created_at,
      users.id AS user_id, users.name, users.username,
      (SELECT COUNT(*) FROM likes WHERE likes.post_id = posts.id) AS like_count,
      (SELECT COUNT(*) FROM comments WHERE comments.post_id = posts.id) AS comment_count,
      EXISTS (SELECT 1 FROM likes WHERE likes.post_id = posts.id AND likes.user_id = ?) AS liked
    FROM posts JOIN users ON users.id = posts.user_id
    ORDER BY posts.created_at DESC, posts.id DESC LIMIT 50
  `),
  post: db.prepare(`
    SELECT posts.id, posts.content, posts.image_url, posts.created_at,
      users.id AS user_id, users.name, users.username
    FROM posts JOIN users ON users.id = posts.user_id WHERE posts.id = ?
  `),
  createPost: db.prepare("INSERT INTO posts (user_id, content, image_url) VALUES (?, ?, ?)"),
  likeExists: db.prepare("SELECT 1 FROM likes WHERE user_id = ? AND post_id = ?"),
  likeInsert: db.prepare("INSERT INTO likes (user_id, post_id) VALUES (?, ?)"),
  likeDelete: db.prepare("DELETE FROM likes WHERE user_id = ? AND post_id = ?"),
  commentInsert: db.prepare("INSERT INTO comments (user_id, post_id, content) VALUES (?, ?, ?)"),
  commentList: db.prepare(`
    SELECT comments.id, comments.content, comments.created_at, users.id AS user_id, users.name, users.username
    FROM comments JOIN users ON users.id = comments.user_id
    WHERE comments.post_id = ? ORDER BY comments.created_at ASC LIMIT 100
  `),
  stories: db.prepare(`
    SELECT stories.id, stories.content, stories.image_url, stories.created_at, stories.expires_at,
      users.id AS user_id, users.name, users.username
    FROM stories JOIN users ON users.id = stories.user_id
    WHERE stories.expires_at > datetime('now') ORDER BY stories.created_at DESC
  `),
  createStory: db.prepare("INSERT INTO stories (user_id, content, image_url, expires_at) VALUES (?, ?, ?, datetime('now', '+24 hours'))"),
  people: db.prepare(`
    SELECT users.id, users.name, users.username, users.bio,
      EXISTS (SELECT 1 FROM follows WHERE follows.follower_id = ? AND follows.followed_id = users.id) AS following,
      CASE
        WHEN EXISTS (
          SELECT 1 FROM friend_requests fr
          WHERE fr.status = 'accepted'
            AND ((fr.requester_id = ? AND fr.addressee_id = users.id)
              OR (fr.requester_id = users.id AND fr.addressee_id = ?))
        ) THEN 'friend'
        WHEN EXISTS (
          SELECT 1 FROM friend_requests fr
          WHERE fr.requester_id = ? AND fr.addressee_id = users.id AND fr.status = 'pending'
        ) THEN 'sent'
        WHEN EXISTS (
          SELECT 1 FROM friend_requests fr
          WHERE fr.requester_id = users.id AND fr.addressee_id = ? AND fr.status = 'pending'
        ) THEN 'received'
        ELSE 'none'
      END AS friendship_status,
      (SELECT fr.id FROM friend_requests fr
        WHERE fr.requester_id = users.id AND fr.addressee_id = ? AND fr.status = 'pending'
        LIMIT 1) AS incoming_request_id
    FROM users WHERE users.id != ? AND (? = '' OR users.name LIKE ? OR users.username LIKE ?)
    ORDER BY users.created_at DESC LIMIT 30
  `),
  friends: db.prepare(`
    SELECT users.id, users.name, users.username, users.bio
    FROM friend_requests
    JOIN users ON users.id = CASE
      WHEN friend_requests.requester_id = ? THEN friend_requests.addressee_id
      ELSE friend_requests.requester_id
    END
    WHERE friend_requests.status = 'accepted'
      AND (friend_requests.requester_id = ? OR friend_requests.addressee_id = ?)
    ORDER BY users.name COLLATE NOCASE
  `),
  incomingFriendRequests: db.prepare(`
    SELECT friend_requests.id, friend_requests.created_at,
      users.id AS user_id, users.name, users.username, users.bio
    FROM friend_requests JOIN users ON users.id = friend_requests.requester_id
    WHERE friend_requests.addressee_id = ? AND friend_requests.status = 'pending'
    ORDER BY friend_requests.created_at DESC
  `),
  outgoingFriendRequests: db.prepare(`
    SELECT friend_requests.id, friend_requests.created_at,
      users.id AS user_id, users.name, users.username, users.bio
    FROM friend_requests JOIN users ON users.id = friend_requests.addressee_id
    WHERE friend_requests.requester_id = ? AND friend_requests.status = 'pending'
    ORDER BY friend_requests.created_at DESC
  `),
  communityList: db.prepare(`
    SELECT communities.id, communities.name, communities.description, communities.topic, communities.emoji,
      (SELECT COUNT(*) FROM memberships WHERE memberships.community_id = communities.id) AS member_count,
      EXISTS (SELECT 1 FROM memberships WHERE memberships.community_id = communities.id AND memberships.user_id = ?) AS joined
    FROM communities ORDER BY member_count DESC, communities.id
  `),
  membershipExists: db.prepare("SELECT 1 FROM memberships WHERE user_id = ? AND community_id = ?"),
  membershipInsert: db.prepare("INSERT INTO memberships (user_id, community_id) VALUES (?, ?)"),
  membershipDelete: db.prepare("DELETE FROM memberships WHERE user_id = ? AND community_id = ?"),
  conversationMember: db.prepare("SELECT 1 FROM conversation_members WHERE conversation_id = ? AND user_id = ?"),
  conversationList: db.prepare(`
    SELECT conversations.id, conversations.title, conversations.is_group, conversations.created_at,
      (SELECT messages.content FROM messages WHERE messages.conversation_id = conversations.id ORDER BY messages.id DESC LIMIT 1) AS last_message,
      (SELECT messages.created_at FROM messages WHERE messages.conversation_id = conversations.id ORDER BY messages.id DESC LIMIT 1) AS last_message_at
    FROM conversations JOIN conversation_members ON conversation_members.conversation_id = conversations.id
    WHERE conversation_members.user_id = ?
    ORDER BY COALESCE(last_message_at, conversations.created_at) DESC
  `),
  messages: db.prepare(`
    SELECT messages.id, messages.content, messages.created_at, messages.read_at,
      users.id AS sender_id, users.name AS sender_name, users.username AS sender_username
    FROM messages JOIN users ON users.id = messages.sender_id
    WHERE messages.conversation_id = ? ORDER BY messages.id ASC LIMIT 100
  `),
  createMessage: db.prepare("INSERT INTO messages (conversation_id, sender_id, content) VALUES (?, ?, ?)"),
  notifications: db.prepare(`
    SELECT notifications.id, notifications.type, notifications.entity_id, notifications.created_at, notifications.read_at,
      users.name AS actor_name, users.username AS actor_username
    FROM notifications LEFT JOIN users ON users.id = notifications.actor_id
    WHERE notifications.user_id = ? ORDER BY notifications.id DESC LIMIT 100
  `),
  createNotification: db.prepare("INSERT INTO notifications (user_id, actor_id, type, entity_id) VALUES (?, ?, ?, ?)"),
};

const authAttempts = new Map();
const maxBodyBytes = 1024 * 1024;
const sessionLifetime = 30 * 24 * 60 * 60 * 1000;

function sendJson(response, status, data, headers = {}) {
  response.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
    ...headers,
  });
  response.end(JSON.stringify(data));
}

function fail(status, message) {
  const error = new Error(message);
  error.status = status;
  throw error;
}

async function readJson(request) {
  let size = 0;
  const chunks = [];
  for await (const chunk of request) {
    size += chunk.length;
    if (size > maxBodyBytes) fail(413, "Request body is too large.");
    chunks.push(chunk);
  }
  if (!chunks.length) return {};
  try {
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (!body || typeof body !== "object" || Array.isArray(body)) fail(400, "A JSON object is required.");
    return body;
  } catch (error) {
    if (error.status) throw error;
    fail(400, "Request body must be valid JSON.");
  }
}

function cleanText(value, field, maxLength, allowEmpty = false) {
  if (typeof value !== "string") fail(400, `${field} must be a string.`);
  const result = value.trim();
  if ((!allowEmpty && !result) || result.length > maxLength) {
    fail(400, `${field} must be ${allowEmpty ? "at most" : "between 1 and"} ${maxLength} characters.`);
  }
  return result;
}

function cleanImageUrl(value) {
  if (value == null || value === "") return null;
  if (typeof value !== "string" || value.length > 2048) fail(400, "Image URL is invalid.");
  let parsed;
  try {
    parsed = new URL(value);
  } catch {
    fail(400, "Image URL must be a valid HTTPS URL.");
  }
  if (parsed.protocol !== "https:") fail(400, "Image URL must use HTTPS.");
  return parsed.href;
}

function hashToken(token) {
  return createHash("sha256").update(token).digest("hex");
}

async function passwordHash(password) {
  const salt = randomBytes(16);
  const derived = await scrypt(password, salt, 64);
  return `${salt.toString("hex")}:${derived.toString("hex")}`;
}

async function passwordMatches(password, storedHash) {
  const [saltHex, hashHex] = storedHash.split(":");
  if (!saltHex || !hashHex) return false;
  const expected = Buffer.from(hashHex, "hex");
  const actual = await scrypt(password, Buffer.from(saltHex, "hex"), expected.length);
  return expected.length === actual.length && timingSafeEqual(expected, actual);
}

function requestIp(request) {
  return request.socket.remoteAddress || "unknown";
}

function checkAuthRate(request) {
  const key = requestIp(request);
  const now = Date.now();
  const current = authAttempts.get(key);
  if (current && current.resetAt > now && current.count >= 10) fail(429, "Too many sign-in attempts. Try again later.");
  if (!current || current.resetAt <= now) authAttempts.set(key, { count: 1, resetAt: now + 15 * 60 * 1000 });
  else current.count += 1;
}

function createSession(userId) {
  const token = randomBytes(32).toString("base64url");
  statements.sessionInsert.run(hashToken(token), userId, Date.now() + sessionLifetime);
  return token;
}

function getSessionToken(cookieHeader = "") {
  const sessionCookie = cookieHeader.split(";").map((part) => part.trim()).find((part) => part.startsWith("vibe_session="));
  return sessionCookie ? sessionCookie.slice("vibe_session=".length) : "";
}

function sessionCookie(token, maxAge = sessionLifetime / 1000) {
  const secure = process.env.NODE_ENV === "production" ? "; Secure" : "";
  return `vibe_session=${token}; HttpOnly; SameSite=Strict; Path=/; Max-Age=${maxAge}${secure}`;
}

function getUser(request) {
  const token = getSessionToken(request.headers.cookie);
  if (!token || token.length > 256) fail(401, "Please sign in to continue.");
  const user = statements.sessionUser.get(hashToken(token), Date.now());
  if (!user) fail(401, "Your session has expired. Please sign in again.");
  request.sessionTokenHash = hashToken(token);
  return user;
}

function verifySameOrigin(request) {
  const origin = request.headers.origin;
  if (origin) {
    let originUrl;
    try {
      originUrl = new URL(origin);
    } catch {
      fail(403, "Cross-origin requests are not allowed.");
    }
    if (originUrl.host !== request.headers.host) fail(403, "Cross-origin requests are not allowed.");
  }
  if (request.headers["sec-fetch-site"] === "cross-site") fail(403, "Cross-site requests are not allowed.");
}

function userDto(row) {
  return {
    id: row.id,
    name: row.name,
    username: row.username,
    email: row.email,
    bio: row.bio || "",
  };
}

function requireInteger(value, field) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) fail(400, `${field} must be a positive integer.`);
  return number;
}

function notifyUser(userId, actorId, type, entityId) {
  if (userId === actorId) return;
  const result = statements.createNotification.run(userId, actorId, type, entityId);
  io.to(`user:${userId}`).emit("notification:new", {
    id: Number(result.lastInsertRowid),
    type,
    entity_id: entityId,
    actor_id: actorId,
  });
}

async function handleApi(request, response, url) {
  const { pathname } = url;
  const method = request.method || "GET";

  if (method === "GET" && pathname === "/api/health") {
    sendJson(response, 200, { ok: true, service: "vibe-api" });
    return;
  }

  if (method === "POST" && (pathname === "/api/auth/register" || pathname === "/api/auth/login")) {
    checkAuthRate(request);
    const body = await readJson(request);
    const isRegister = pathname.endsWith("register");
    const email = cleanText(body.email, "Email", 254).toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) fail(400, "Enter a valid email address.");
    const password = cleanText(body.password, "Password", 128);
    if (password.length < 10) fail(400, "Password must contain at least 10 characters.");

    let user;
    if (isRegister) {
      const name = cleanText(body.name, "Name", 60);
      const username = cleanText(body.username, "Username", 24).replace(/^@/, "").toLowerCase();
      if (!/^[a-z0-9._]{3,24}$/.test(username)) fail(400, "Username must be 3–24 characters using letters, numbers, dots, or underscores.");
      const hash = await passwordHash(password);
      try {
        const result = db.prepare("INSERT INTO users (name, username, email, password_hash) VALUES (?, ?, ?, ?)").run(name, username, email, hash);
        user = statements.userById.get(Number(result.lastInsertRowid));
      } catch (error) {
        if (error.code === "ERR_SQLITE_CONSTRAINT_UNIQUE") fail(409, "That email or username is already in use.");
        throw error;
      }
    } else {
      user = statements.userByEmail.get(email);
      if (!user || !(await passwordMatches(password, user.password_hash))) fail(401, "Email or password is incorrect.");
    }

    authAttempts.delete(requestIp(request));
    if (isRegister) {
      sendJson(response, 201, { user: userDto(user), requires_login: true });
      return;
    }
    const token = createSession(user.id);
    sendJson(response, 200, { user: userDto(user) }, { "set-cookie": sessionCookie(token) });
    return;
  }

  const user = getUser(request);
  if (method !== "GET" && method !== "HEAD") verifySameOrigin(request);

  if (method === "POST" && pathname === "/api/auth/logout") {
    db.prepare("DELETE FROM sessions WHERE token_hash = ?").run(request.sessionTokenHash);
    sendJson(response, 200, { ok: true }, { "set-cookie": sessionCookie("", 0) });
    return;
  }
  if (method === "GET" && pathname === "/api/me") {
    sendJson(response, 200, { user: userDto(user) });
    return;
  }
  if (method === "PATCH" && pathname === "/api/me") {
    const body = await readJson(request);
    const name = cleanText(body.name, "Name", 60);
    const bio = cleanText(body.bio ?? "", "Bio", 300, true);
    db.prepare("UPDATE users SET name = ?, bio = ? WHERE id = ?").run(name, bio, user.id);
    sendJson(response, 200, { user: userDto(statements.userById.get(user.id)) });
    return;
  }
  if (method === "GET" && pathname === "/api/feed") {
    sendJson(response, 200, { posts: statements.feed.all(user.id) });
    return;
  }
  if (method === "POST" && pathname === "/api/posts") {
    const body = await readJson(request);
    const content = cleanText(body.content, "Post", 5000);
    const imageUrl = cleanImageUrl(body.image_url);
    const result = statements.createPost.run(user.id, content, imageUrl);
    sendJson(response, 201, { post: statements.post.get(Number(result.lastInsertRowid)) });
    return;
  }

  let match = pathname.match(/^\/api\/posts\/(\d+)\/like$/);
  if (method === "POST" && match) {
    const postId = requireInteger(match[1], "Post ID");
    if (!statements.post.get(postId)) fail(404, "Post not found.");
    const exists = statements.likeExists.get(user.id, postId);
    if (exists) statements.likeDelete.run(user.id, postId);
    else {
      statements.likeInsert.run(user.id, postId);
      const post = statements.post.get(postId);
      notifyUser(post.user_id, user.id, "like", postId);
    }
    const count = db.prepare("SELECT COUNT(*) AS count FROM likes WHERE post_id = ?").get(postId).count;
    sendJson(response, 200, { liked: !exists, like_count: count });
    return;
  }

  match = pathname.match(/^\/api\/posts\/(\d+)\/comments$/);
  if (match && method === "GET") {
    const postId = requireInteger(match[1], "Post ID");
    if (!statements.post.get(postId)) fail(404, "Post not found.");
    sendJson(response, 200, { comments: statements.commentList.all(postId) });
    return;
  }
  if (match && method === "POST") {
    const postId = requireInteger(match[1], "Post ID");
    const post = statements.post.get(postId);
    if (!post) fail(404, "Post not found.");
    const { content } = await readJson(request);
    const comment = cleanText(content, "Comment", 2000);
    const result = statements.commentInsert.run(user.id, postId, comment);
    notifyUser(post.user_id, user.id, "comment", postId);
    const created = db.prepare(`
      SELECT comments.id, comments.content, comments.created_at, users.id AS user_id, users.name, users.username
      FROM comments JOIN users ON users.id = comments.user_id WHERE comments.id = ?
    `).get(Number(result.lastInsertRowid));
    sendJson(response, 201, { comment: created });
    return;
  }

  if (method === "GET" && pathname === "/api/stories") {
    sendJson(response, 200, { stories: statements.stories.all() });
    return;
  }
  if (method === "POST" && pathname === "/api/stories") {
    const body = await readJson(request);
    const content = cleanText(body.content, "Story", 1000, true);
    const imageUrl = cleanImageUrl(body.image_url);
    if (!content && !imageUrl) fail(400, "A story needs text or an image.");
    const result = statements.createStory.run(user.id, content, imageUrl);
    sendJson(response, 201, { id: Number(result.lastInsertRowid), expires_in_hours: 24 });
    return;
  }

  if (method === "GET" && pathname === "/api/users") {
    const query = (url.searchParams.get("q") || "").trim().slice(0, 60);
    sendJson(response, 200, {
      users: statements.people.all(
        user.id, user.id, user.id, user.id, user.id, user.id, user.id,
        query, `%${query}%`, `%${query}%`,
      ),
    });
    return;
  }
  if (method === "GET" && pathname === "/api/friends") {
    sendJson(response, 200, { friends: statements.friends.all(user.id, user.id, user.id) });
    return;
  }
  if (method === "GET" && pathname === "/api/friend-requests") {
    sendJson(response, 200, {
      incoming: statements.incomingFriendRequests.all(user.id),
      outgoing: statements.outgoingFriendRequests.all(user.id),
    });
    return;
  }
  if (method === "POST" && pathname === "/api/friend-requests") {
    const body = await readJson(request);
    const targetId = requireInteger(body.user_id, "User ID");
    if (targetId === user.id) fail(400, "You cannot add yourself as a friend.");
    if (!statements.userById.get(targetId)) fail(404, "User not found.");

    const accepted = db.prepare(`
      SELECT id FROM friend_requests
      WHERE status = 'accepted'
        AND ((requester_id = ? AND addressee_id = ?) OR (requester_id = ? AND addressee_id = ?))
    `).get(user.id, targetId, targetId, user.id);
    if (accepted) {
      sendJson(response, 200, { status: "friend" });
      return;
    }

    const reverse = db.prepare(`
      SELECT id FROM friend_requests
      WHERE requester_id = ? AND addressee_id = ? AND status = 'pending'
    `).get(targetId, user.id);
    if (reverse) {
      db.prepare("UPDATE friend_requests SET status = 'accepted', updated_at = CURRENT_TIMESTAMP WHERE id = ?").run(reverse.id);
      notifyUser(targetId, user.id, "friend_accepted", reverse.id);
      sendJson(response, 200, { status: "friend", request_id: reverse.id });
      return;
    }

    const outgoing = db.prepare(`
      SELECT id, status FROM friend_requests WHERE requester_id = ? AND addressee_id = ?
    `).get(user.id, targetId);
    if (outgoing?.status === "pending") {
      sendJson(response, 200, { status: "sent", request_id: outgoing.id });
      return;
    }
    if (outgoing) {
      db.prepare("UPDATE friend_requests SET status = 'pending', created_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP WHERE id = ?").run(outgoing.id);
      notifyUser(targetId, user.id, "friend_request", outgoing.id);
      sendJson(response, 200, { status: "sent", request_id: outgoing.id });
      return;
    }

    const result = db.prepare("INSERT INTO friend_requests (requester_id, addressee_id) VALUES (?, ?)").run(user.id, targetId);
    const requestId = Number(result.lastInsertRowid);
    notifyUser(targetId, user.id, "friend_request", requestId);
    sendJson(response, 201, { status: "sent", request_id: requestId });
    return;
  }
  match = pathname.match(/^\/api\/friend-requests\/(\d+)\/(accept|decline)$/);
  if (method === "POST" && match) {
    const requestId = requireInteger(match[1], "Request ID");
    const requestRow = db.prepare("SELECT id, requester_id, addressee_id, status FROM friend_requests WHERE id = ?").get(requestId);
    if (!requestRow || requestRow.addressee_id !== user.id) fail(404, "Friend request not found.");
    if (requestRow.status !== "pending") fail(409, "This friend request has already been handled.");
    const status = match[2] === "accept" ? "accepted" : "declined";
    db.prepare("UPDATE friend_requests SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?").run(status, requestId);
    if (status === "accepted") notifyUser(requestRow.requester_id, user.id, "friend_accepted", requestId);
    sendJson(response, 200, { status: status === "accepted" ? "friend" : "declined" });
    return;
  }
  match = pathname.match(/^\/api\/users\/(\d+)\/follow$/);
  if (method === "POST" && match) {
    const targetId = requireInteger(match[1], "User ID");
    if (!statements.userById.get(targetId)) fail(404, "User not found.");
    if (targetId === user.id) fail(400, "You cannot follow yourself.");
    const followed = db.prepare("SELECT 1 FROM follows WHERE follower_id = ? AND followed_id = ?").get(user.id, targetId);
    if (followed) db.prepare("DELETE FROM follows WHERE follower_id = ? AND followed_id = ?").run(user.id, targetId);
    else {
      db.prepare("INSERT INTO follows (follower_id, followed_id) VALUES (?, ?)").run(user.id, targetId);
      notifyUser(targetId, user.id, "follow", user.id);
    }
    sendJson(response, 200, { following: !followed });
    return;
  }

  if (method === "GET" && pathname === "/api/communities") {
    sendJson(response, 200, { communities: statements.communityList.all(user.id) });
    return;
  }
  if (method === "POST" && pathname === "/api/communities") {
    const body = await readJson(request);
    const name = cleanText(body.name, "Community name", 60);
    const topic = cleanText(body.topic, "Topic", 40);
    const description = typeof body.description === "string" ? cleanText(body.description, "Description", 240, true) : "";
    try {
      const result = db.prepare("INSERT INTO communities (name, description, topic) VALUES (?, ?, ?)").run(name, description, topic);
      statements.membershipInsert.run(user.id, Number(result.lastInsertRowid));
      sendJson(response, 201, { id: Number(result.lastInsertRowid), name, description, topic });
    } catch (error) {
      if (error.code === "ERR_SQLITE_CONSTRAINT_UNIQUE") fail(409, "A community with that name already exists.");
      throw error;
    }
    return;
  }
  match = pathname.match(/^\/api\/communities\/(\d+)\/join$/);
  if (method === "POST" && match) {
    const communityId = requireInteger(match[1], "Community ID");
    if (!db.prepare("SELECT 1 FROM communities WHERE id = ?").get(communityId)) fail(404, "Community not found.");
    const joined = statements.membershipExists.get(user.id, communityId);
    if (joined) statements.membershipDelete.run(user.id, communityId);
    else statements.membershipInsert.run(user.id, communityId);
    sendJson(response, 200, { joined: !joined });
    return;
  }

  if (method === "GET" && pathname === "/api/notifications") {
    sendJson(response, 200, { notifications: statements.notifications.all(user.id) });
    return;
  }
  if (method === "POST" && pathname === "/api/notifications/read") {
    db.prepare("UPDATE notifications SET read_at = CURRENT_TIMESTAMP WHERE user_id = ? AND read_at IS NULL").run(user.id);
    sendJson(response, 200, { ok: true });
    return;
  }

  if (method === "GET" && pathname === "/api/conversations") {
    sendJson(response, 200, { conversations: statements.conversationList.all(user.id) });
    return;
  }
  if (method === "POST" && pathname === "/api/conversations") {
    const body = await readJson(request);
    const isGroup = Array.isArray(body.user_ids);
    const otherUserIds = isGroup
      ? [...new Set(body.user_ids.map((id) => requireInteger(id, "User ID")))]
      : [requireInteger(body.user_id, "User ID")];
    if (otherUserIds.length < (isGroup ? 2 : 1) || otherUserIds.length > 19) {
      fail(400, "A group chat needs 2–19 other members.");
    }
    if (otherUserIds.includes(user.id)) fail(400, "You are already included in the conversation.");
    if (otherUserIds.some((id) => !statements.userById.get(id))) fail(404, "A user was not found.");
    if (!isGroup) {
      const existing = db.prepare(`
        SELECT c.id FROM conversations c
        JOIN conversation_members a ON a.conversation_id = c.id AND a.user_id = ?
        JOIN conversation_members b ON b.conversation_id = c.id AND b.user_id = ?
        WHERE c.is_group = 0 LIMIT 1
      `).get(user.id, otherUserIds[0]);
      if (existing) {
        sendJson(response, 200, { conversation_id: existing.id });
        return;
      }
    }
    const title = isGroup ? cleanText(body.title, "Group name", 60) : null;
    const createConversation = db.prepare("INSERT INTO conversations (is_group, title) VALUES (?, ?)");
    const addMember = db.prepare("INSERT INTO conversation_members (conversation_id, user_id) VALUES (?, ?)");
    let conversationId;
    db.exec("BEGIN IMMEDIATE");
    try {
      const result = createConversation.run(isGroup ? 1 : 0, title);
      conversationId = Number(result.lastInsertRowid);
      addMember.run(conversationId, user.id);
      for (const otherUserId of otherUserIds) addMember.run(conversationId, otherUserId);
      db.exec("COMMIT");
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
    sendJson(response, 201, { conversation_id: conversationId, is_group: isGroup });
    return;
  }
  match = pathname.match(/^\/api\/conversations\/(\d+)\/messages$/);
  if (match) {
    const conversationId = requireInteger(match[1], "Conversation ID");
    if (!statements.conversationMember.get(conversationId, user.id)) fail(404, "Conversation not found.");
    if (method === "GET") {
      db.prepare(`
        UPDATE messages SET read_at = CURRENT_TIMESTAMP
        WHERE conversation_id = ? AND sender_id != ? AND read_at IS NULL
      `).run(conversationId, user.id);
      sendJson(response, 200, { messages: statements.messages.all(conversationId) });
      return;
    }
    if (method === "POST") {
      const body = await readJson(request);
      const content = cleanText(body.content, "Message", 4000);
      const result = statements.createMessage.run(conversationId, user.id, content);
      const message = db.prepare(`
        SELECT messages.id, messages.conversation_id, messages.content, messages.created_at,
          users.id AS sender_id, users.name AS sender_name, users.username AS sender_username
        FROM messages JOIN users ON users.id = messages.sender_id WHERE messages.id = ?
      `).get(Number(result.lastInsertRowid));
      io.to(`conversation:${conversationId}`).emit("message:new", message);
      const recipients = db.prepare("SELECT user_id FROM conversation_members WHERE conversation_id = ? AND user_id != ?").all(conversationId, user.id);
      for (const recipient of recipients) notifyUser(recipient.user_id, user.id, "message", conversationId);
      sendJson(response, 201, { message });
      return;
    }
  }

  match = pathname.match(/^\/api\/messages\/(\d+)$/);
  if (match && (method === "PATCH" || method === "DELETE")) {
    const messageId = requireInteger(match[1], "Message ID");
    const message = db.prepare("SELECT id, sender_id, conversation_id FROM messages WHERE id = ?").get(messageId);
    if (!message) fail(404, "Message not found.");
    if (message.sender_id !== user.id) fail(403, "You can only manage your own messages.");
    if (method === "DELETE") {
      db.prepare("DELETE FROM messages WHERE id = ?").run(messageId);
      io.to(`conversation:${message.conversation_id}`).emit("message:deleted", { id: messageId });
      sendJson(response, 200, { ok: true });
      return;
    }
    const { content } = await readJson(request);
    const updatedContent = cleanText(content, "Message", 4000);
    db.prepare("UPDATE messages SET content = ? WHERE id = ?").run(updatedContent, messageId);
    sendJson(response, 200, { id: messageId, content: updatedContent });
    return;
  }

  fail(404, "API endpoint not found.");
}

function serveApp(response) {
  const file = path.join(root, "Chat.html");
  if (!existsSync(file)) {
    sendJson(response, 404, { error: "Chat.html was not found." });
    return;
  }
  response.writeHead(200, {
    "content-type": "text/html; charset=utf-8",
    "cache-control": "no-cache",
    "x-content-type-options": "nosniff",
    "x-frame-options": "DENY",
    "referrer-policy": "strict-origin-when-cross-origin",
    "content-security-policy": "default-src 'self'; base-uri 'self'; form-action 'self'; object-src 'none'; img-src 'self' https: data:; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; script-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; frame-ancestors 'none'",
  });
  createReadStream(file).pipe(response);
}

async function handleRequest(request, response) {
  try {
    const url = new URL(request.url || "/", `http://${request.headers.host || "localhost"}`);
    if (url.pathname.startsWith("/api/")) {
      await handleApi(request, response, url);
      return;
    }
    if ((url.pathname === "/" || url.pathname === "/Chat.html") && request.method === "GET") {
      serveApp(response);
      return;
    }
    if (url.pathname === "/health") {
      sendJson(response, 200, { ok: true, service: "vibe-api" });
      return;
    }
    sendJson(response, 404, { error: "Not found." });
  } catch (error) {
    if (response.headersSent) {
      response.destroy(error);
      return;
    }
    const status = Number.isInteger(error.status) ? error.status : 500;
    if (status === 500) console.error(error);
    sendJson(response, status, { error: status === 500 ? "An unexpected server error occurred." : error.message });
  }
}

io.use((socket, next) => {
  const origin = socket.handshake.headers.origin;
  if (origin) {
    let originUrl;
    try {
      originUrl = new URL(origin);
    } catch {
      next(new Error("Cross-origin socket connections are not allowed."));
      return;
    }
    if (originUrl.host !== socket.handshake.headers.host) {
      next(new Error("Cross-origin socket connections are not allowed."));
      return;
    }
  }
  const token = getSessionToken(socket.handshake.headers.cookie);
  if (typeof token !== "string" || token.length > 256) {
    next(new Error("Authentication required."));
    return;
  }
  const user = statements.sessionUser.get(hashToken(token), Date.now());
  if (!user) {
    next(new Error("Authentication required."));
    return;
  }
  socket.data.user = user;
  next();
});

io.on("connection", (socket) => {
  const user = socket.data.user;
  socket.join(`user:${user.id}`);
  socket.on("conversation:join", (conversationId) => {
    const id = Number(conversationId);
    if (Number.isSafeInteger(id) && id > 0 && statements.conversationMember.get(id, user.id)) {
      socket.join(`conversation:${id}`);
    }
  });
  socket.on("conversation:leave", (conversationId) => {
    socket.leave(`conversation:${Number(conversationId)}`);
  });
});

httpServer.listen(port, "0.0.0.0", () => {
  console.log(`VIBE is running at http://localhost:${port}`);
});

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => {
    io.close();
    db.close();
    process.exit(0);
  });
}
