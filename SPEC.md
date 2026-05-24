# Implementation Specification: Valkey-Powered E-Commerce Backend

This document is a comprehensive implementation specification for the Valkey-powered backend of the e-commerce platform. It covers architecture, shared infrastructure, all 14 subsystems, data contracts, testing strategy, and deployment configuration.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Shared Infrastructure](#2-shared-infrastructure)
3. [Subsystem 1: User Authentication](#3-subsystem-1-user-authentication)
4. [Subsystem 2: Product Catalog](#4-subsystem-2-product-catalog)
5. [Subsystem 3: Shopping Cart with Coupons](#5-subsystem-3-shopping-cart-with-coupons)
6. [Subsystem 4: Trending Products](#6-subsystem-4-trending-products)
7. [Subsystem 5: Ads](#7-subsystem-5-ads)
8. [Subsystem 6: Full-Text Search](#8-subsystem-6-full-text-search)
9. [Subsystem 7: Vector Similarity Search](#9-subsystem-7-vector-similarity-search)
10. [Subsystem 8: Analytics with Prometheus](#10-subsystem-8-analytics-with-prometheus)
11. [Subsystem 9: Observability with OpenSearch](#11-subsystem-9-observability-with-opensearch)
12. [Subsystem 10: Checkout with Inventory Tracking](#12-subsystem-10-checkout-with-inventory-tracking)
13. [Subsystem 11: Delivery with Geolocation](#13-subsystem-11-delivery-with-geolocation)
14. [Subsystem 12: Rate Limiting](#14-subsystem-12-rate-limiting)
15. [Subsystem 13: Real-time Recommendations](#15-subsystem-13-real-time-recommendations)
16. [Subsystem 14: Agentic Search](#16-subsystem-14-agentic-search)
17. [Data Contracts](#17-data-contracts)
18. [Testing Strategy](#18-testing-strategy)
19. [Deployment and DevOps](#19-deployment-and-devops)

---

## 1. Architecture Overview

### 1.1 Tech Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| Runtime | Node.js | 20+ LTS |
| Framework | Express.js | 4.x |
| Language | TypeScript | 5.x |
| Valkey Client | ioredis | 5.x |
| Data Store | Valkey (valkey-bundle) | 9-alpine |
| Password Hashing | bcrypt | 5.x |
| ID Generation | uuid (v7) | 9.x |
| Validation | zod | 3.x |
| Testing | Jest | 29.x |
| Containerization | Docker + Docker Compose | latest |

### 1.2 Frontend (Existing)

- React 18 with Create React App
- React Router v6 for routing
- Bootstrap 5 for styling
- Runs on port 3000

### 1.3 Backend Project Structure

```
backend/
├── src/
│   ├── config/
│   │   ├── index.ts              # Environment variables, app config
│   │   ├── valkey.ts             # Valkey connection setup
│   │   └── rateLimits.ts         # Rate limit configuration per endpoint
│   ├── middleware/
│   │   ├── cors.ts               # CORS for frontend at :3000
│   │   ├── auth.ts               # Session validation middleware
│   │   ├── rateLimiter.ts        # Rate limiting middleware
│   │   ├── requestId.ts          # Request ID / trace ID generation
│   │   ├── requestLogger.ts      # Structured request logging
│   │   ├── errorHandler.ts       # Global error handler
│   │   └── metrics.ts            # Request metrics collection
│   ├── routes/
│   │   ├── auth.ts               # /api/auth/*
│   │   ├── products.ts           # /api/products/*
│   │   ├── categories.ts         # /api/categories/*
│   │   ├── cart.ts               # /api/cart/*
│   │   ├── trending.ts           # /api/trending/*
│   │   ├── ads.ts                # /api/ads/*
│   │   ├── search.ts             # /api/search/*
│   │   ├── analytics.ts          # /api/analytics/*
│   │   ├── observability.ts      # /api/observability/*
│   │   ├── checkout.ts           # /api/checkout/*
│   │   ├── orders.ts             # /api/orders/*
│   │   ├── delivery.ts           # /api/delivery/*
│   │   ├── recommendations.ts    # /api/recommendations/*
│   │   ├── agent.ts              # /api/agent/*
│   │   └── health.ts             # /api/health, /metrics
│   ├── services/
│   │   ├── authService.ts
│   │   ├── productService.ts
│   │   ├── cartService.ts
│   │   ├── trendingService.ts
│   │   ├── adService.ts
│   │   ├── searchService.ts
│   │   ├── vectorSearchService.ts
│   │   ├── analyticsService.ts
│   │   ├── observabilityService.ts
│   │   ├── checkoutService.ts
│   │   ├── deliveryService.ts
│   │   ├── rateLimitService.ts
│   │   ├── recommendationService.ts
│   │   └── agentService.ts
│   ├── utils/
│   │   ├── id.ts                 # UUIDv7 generation with domain prefix
│   │   ├── errors.ts             # Custom error classes
│   │   ├── lua/                  # Lua scripts for atomic operations
│   │   │   ├── inventoryReserve.lua
│   │   │   ├── tokenBucket.lua
│   │   │   └── slidingWindow.lua
│   │   └── helpers.ts            # Shared utility functions
│   ├── scripts/
│   │   ├── seed.ts               # Data seeding script
│   │   ├── createIndexes.ts      # FT.CREATE index setup
│   │   └── migrate.ts            # Data migration helpers
│   └── app.ts                    # Express app setup
│   └── server.ts                 # Server entry point
├── tests/
│   ├── unit/
│   ├── integration/
│   └── helpers/
├── package.json
├── tsconfig.json
├── jest.config.ts
├── Dockerfile
└── .env.example
```

### 1.4 API Design Principles

- RESTful with JSON request/response bodies
- All endpoints versioned under `/api/` prefix
- Standard HTTP status codes (200, 201, 400, 401, 403, 404, 409, 429, 500)
- Consistent error response format across all endpoints
- Request tracing via `X-Request-Id` and `X-Trace-Id` headers
- Pagination via `?page=1&pageSize=20` or cursor-based `?cursor=xxx&limit=20`
- Filtering via query parameters
- Sorting via `?sort=field_asc` or `?sort=field_desc`

---

## 2. Shared Infrastructure

### 2.1 Valkey Connection Management

```typescript
// src/config/valkey.ts
import Redis from 'ioredis';

const valkey = new Redis(process.env.VALKEY_URL || 'redis://localhost:6379', {
  maxRetriesPerRequest: 3,
  retryStrategy(times: number) {
    const delay = Math.min(times * 50, 2000);
    return delay;
  },
  reconnectOnError(err: Error) {
    const targetErrors = ['READONLY', 'ECONNRESET', 'ECONNREFUSED'];
    return targetErrors.some(e => err.message.includes(e));
  },
  lazyConnect: false,
  enableReadyCheck: true,
  connectTimeout: 10000,
  commandTimeout: 5000,
});
```

**Connection Pool**: ioredis maintains a single TCP connection with built-in command pipelining. For high-throughput scenarios, create a cluster of connections:

```typescript
// For scenarios needing parallel connections
const pool = Array.from({ length: 4 }, () =>
  new Redis(process.env.VALKEY_URL || 'redis://localhost:6379')
);
```

### 2.2 Middleware Stack

The middleware is applied in this order:

1. **Request ID / Tracing** - Assigns `X-Request-Id` header (UUIDv4) to every request
2. **CORS** - Allows requests from frontend at `http://localhost:3000`
3. **Request Logging** - Structured JSON logs with timing
4. **Rate Limiting** - Per-user/per-endpoint rate checks
5. **Auth Session Validation** - Validates session token from `Authorization: Bearer <token>` header
6. **Route Handlers** - Business logic
7. **Error Handler** - Catches all errors, returns standard error format

### 2.3 UUIDv7 ID Generation

```typescript
// src/utils/id.ts
import { v7 as uuidv7 } from 'uuid';

type Domain = 'user' | 'product' | 'category' | 'vendor' | 'order' | 'addr' | 'ad' | 'session';

export function createId(domain: Domain): string {
  return `${domain}:${uuidv7()}`;
}

export function parseId(id: string): { domain: string; uuid: string } {
  const colonIndex = id.indexOf(':');
  return {
    domain: id.substring(0, colonIndex),
    uuid: id.substring(colonIndex + 1),
  };
}
```

### 2.4 Standard Error Response Format

```typescript
// All error responses follow this structure
interface ErrorResponse {
  error: string;       // Machine-readable error code (e.g., "validation_error")
  message: string;     // Human-readable description
  details?: Record<string, unknown>; // Additional context (field errors, etc.)
}
```

Common error codes:

| Code | HTTP Status | Description |
|------|------------|-------------|
| `validation_error` | 400 | Request body/params failed validation |
| `unauthorized` | 401 | Missing or invalid session token |
| `forbidden` | 403 | Insufficient permissions |
| `not_found` | 404 | Resource does not exist |
| `conflict` | 409 | Resource already exists or state conflict |
| `rate_limit_exceeded` | 429 | Too many requests |
| `internal_error` | 500 | Unexpected server error |

### 2.5 Performance Targets

| Operation | Target Latency |
|-----------|---------------|
| Key-value read (GET/SET) | < 1ms |
| JSON document read (JSON.GET) | < 5ms |
| Full-text search (FT.SEARCH) | < 10ms |
| Vector search (KNN) | < 10ms |
| Geospatial query (GEOSEARCH) | < 5ms |
| Rate limit check | < 2ms |

### 2.6 Key Naming Conventions

Primary entities use the entity ID directly as the Valkey key:

```
user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e          -> user JSON document
product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f       -> product JSON document
order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b         -> order JSON document
```

Derived/secondary data structures use `{purpose}:{qualifier}`:

```
cart:{userId}                                        -> user's cart hash
session:{token}                                      -> session string
trending:global:{window}                             -> sorted set
trending:category:{categoryId}:{window}              -> sorted set
ratelimit:{userId}:{endpoint}:{window}               -> counter
category_products:{categoryId}                       -> sorted set index
copurchase:{productId}                               -> sorted set
```

---

## 3. Subsystem 1: User Authentication

### 3.1 Overview

Implement user registration, login, and session management using Valkey as the session store. Passwords are hashed with bcrypt and sessions are stored as Valkey strings with TTL for automatic expiration.

### 3.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `user:{uuidv7}` | JSON | None | User profile document |
| `user_email:{email}` | String | None | Maps email to userId for login lookup |
| `session:{token}` | String | 86400s (24h) | Maps session token to userId |
| `login_attempts:{email}` | String (counter) | 900s (15min) | Failed login attempt counter |

### 3.3 Valkey Commands

```
# Store user profile
JSON.SET user:{id} $ '{...user JSON...}'

# Email-to-ID index for login lookup
SET user_email:{email} {userId}

# Create session (expires in 24 hours)
SET session:{token} {userId} EX 86400

# Validate session
GET session:{token}

# Refresh session TTL on activity
EXPIRE session:{token} 86400

# Logout - delete session
DEL session:{token}

# Track failed login attempts
INCR login_attempts:{email}
EXPIRE login_attempts:{email} 900
GET login_attempts:{email}
```

### 3.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| POST | `/api/auth/register` | No | Create new user account |
| POST | `/api/auth/login` | No | Authenticate and return session token |
| POST | `/api/auth/logout` | Yes | Invalidate current session |
| GET | `/api/auth/me` | Yes | Get current authenticated user profile |
| POST | `/api/auth/refresh` | Yes | Refresh session TTL |

#### POST `/api/auth/register`

**Request Body:**
```json
{
  "email": "priya.sharma@example.com",
  "password": "SecureP@ss123",
  "firstName": "Priya",
  "lastName": "Sharma",
  "phone": "+91-9876543210"
}
```

**Response (201 Created):**
```json
{
  "id": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
  "email": "priya.sharma@example.com",
  "firstName": "Priya",
  "lastName": "Sharma",
  "token": "sess_abc123..."
}
```

**Error (409 Conflict):**
```json
{
  "error": "conflict",
  "message": "Email already registered",
  "details": { "field": "email" }
}
```

#### POST `/api/auth/login`

**Request Body:**
```json
{
  "email": "priya.sharma@example.com",
  "password": "SecureP@ss123"
}
```

**Response (200 OK):**
```json
{
  "id": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
  "email": "priya.sharma@example.com",
  "firstName": "Priya",
  "lastName": "Sharma",
  "token": "sess_abc123..."
}
```

**Error (401 Unauthorized):**
```json
{
  "error": "unauthorized",
  "message": "Invalid email or password"
}
```

**Error (429 Too Many Requests):**
```json
{
  "error": "rate_limit_exceeded",
  "message": "Too many login attempts. Try again in 15 minutes.",
  "details": { "retryAfter": 900 }
}
```

#### GET `/api/auth/me`

**Response (200 OK):**
```json
{
  "id": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
  "email": "priya.sharma@example.com",
  "firstName": "Priya",
  "lastName": "Sharma",
  "phone": "+91-9876543210",
  "avatar": "/assets/avatars/priya.jpg",
  "role": "customer",
  "addresses": [],
  "preferences": { "currency": "INR", "language": "en", "notifications": true },
  "createdAt": "2025-01-15T10:30:00Z",
  "lastLoginAt": "2025-05-20T14:22:00Z"
}
```

### 3.5 Implementation Notes

- Use bcrypt with cost factor 12 for password hashing
- Generate session tokens using UUIDv4 (not UUIDv7, as sessions are not ordered entities)
- On login, update `lastLoginAt` field via `JSON.SET user:{id} $.lastLoginAt "{timestamp}"`
- Rate limit: max 5 failed login attempts per email per 15 minutes
- On successful login, reset the failed login counter: `DEL login_attempts:{email}`

### 3.6 Acceptance Criteria

- Passwords are never stored in plaintext (bcrypt hash stored)
- Sessions expire after 24 hours of inactivity
- Failed login attempts are rate-limited (max 5 per 15 minutes)
- Concurrent sessions per user are tracked
- Registration rejects duplicate emails

---

## 4. Subsystem 2: Product Catalog

### 4.1 Overview

Build a product catalog service that stores and retrieves products, categories, and vendor information using Valkey JSON. Support hierarchical categories, filtering by multiple criteria, and paginated listings.

### 4.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `product:{uuidv7}` | JSON | None | Product document |
| `category:{uuidv7}` | JSON | None | Category document |
| `vendor:{uuidv7}` | JSON | None | Vendor document |
| `category_products:{categoryId}` | Sorted Set | None | Products in category (score=timestamp) |
| `brand_products:{brand}` | Set | None | Product IDs by brand |
| `price_index` | Sorted Set | None | All products scored by price (in paise) |
| `vendor_products:{vendorId}` | Sorted Set | None | Products by vendor (score=timestamp) |

### 4.3 Valkey Commands

```
# Store product
JSON.SET product:{id} $ '{...product JSON...}'

# Get full product
JSON.GET product:{id}

# Get specific fields (partial read)
JSON.GET product:{id} $.name $.price $.ratings

# Update specific field
JSON.SET product:{id} $.inventory.quantity 138

# Store category
JSON.SET category:{id} $ '{...category JSON...}'

# Index product in category (score = unix timestamp ms)
ZADD category_products:{categoryId} {timestamp} {productId}

# Get products in category (paginated, newest first)
ZREVRANGEBYSCORE category_products:{categoryId} +inf -inf LIMIT {offset} {count}

# Brand index
SADD brand_products:{brand} {productId}

# Price range index
ZADD price_index {priceInPaise} {productId}
ZRANGEBYSCORE price_index {minPrice} {maxPrice} LIMIT {offset} {count}

# Vendor products index
ZADD vendor_products:{vendorId} {timestamp} {productId}
```

### 4.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/products` | No | List products with filters and pagination |
| GET | `/api/products/:id` | No | Get single product by ID |
| POST | `/api/products` | Yes (vendor/admin) | Create a new product |
| PATCH | `/api/products/:id` | Yes (vendor/admin) | Update product fields |
| GET | `/api/categories` | No | List all categories (tree structure) |
| GET | `/api/categories/:id/products` | No | Get products in a category |
| GET | `/api/vendors/:id/products` | No | Get products by vendor |

#### GET `/api/products`

**Query Parameters:**
- `category` - Filter by categoryId
- `brand` - Filter by brand name
- `minPrice` - Minimum price in paise
- `maxPrice` - Maximum price in paise
- `sort` - One of: `price_asc`, `price_desc`, `rating_desc`, `newest`
- `page` - Page number (default: 1)
- `pageSize` - Items per page (default: 20, max: 100)

**Response (200 OK):**
```json
{
  "products": [
    {
      "id": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "name": "Galaxy Ultra Pro 256GB",
      "slug": "galaxy-ultra-pro-256gb",
      "shortDescription": "200MP camera, 6.8\" AMOLED, 5000mAh",
      "categoryId": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c",
      "brand": "Samsung",
      "price": { "amount": 89999, "currency": "INR", "compareAt": 99999 },
      "images": [{ "url": "/assets/products/galaxy-ultra-front.jpg", "alt": "Front view", "isPrimary": true }],
      "ratings": { "average": 4.6, "count": 2341 },
      "status": "active"
    }
  ],
  "total": 342,
  "page": 1,
  "pageSize": 20,
  "totalPages": 18
}
```

#### GET `/api/categories`

**Response (200 OK):**
```json
{
  "categories": [
    {
      "id": "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
      "name": "Electronics",
      "slug": "electronics",
      "icon": "desktop",
      "parentId": null,
      "children": [
        {
          "id": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c",
          "name": "Smartphones",
          "slug": "smartphones",
          "icon": "device-mobile",
          "parentId": "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
          "children": []
        }
      ]
    }
  ]
}
```

### 4.5 Implementation Notes

- Build the category tree in application code by fetching all categories and assembling the hierarchy
- For filtering by multiple criteria (brand + price range), use set intersection: `SINTER brand_products:{brand}` then filter by price in application
- Cursor-based pagination alternative: use `ZSCAN` or `ZRANGEBYSCORE` with last-seen score as cursor
- Cache the full category tree with a short TTL (60s) since it changes infrequently

### 4.6 Acceptance Criteria

- Products are stored as JSON documents with all fields from the data contract
- Category tree supports 2+ levels of nesting
- Filtering by price range, brand, and category works correctly
- Pagination returns consistent results
- Partial updates work without overwriting the entire document

---

## 5. Subsystem 3: Shopping Cart with Coupons

### 5.1 Overview

Implement a persistent shopping cart with coupon/discount code support. Carts use Valkey Hashes for fast field-level operations. Guest carts are tied to session IDs and merge into user carts on login.

### 5.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `cart:{userId}` | Hash | 604800s (7d) | Cart items (field=productId, value=quantity) |
| `cart:guest:{sessionId}` | Hash | 604800s (7d) | Guest cart before login |
| `coupon:{code}` | JSON | None | Coupon definition and rules |
| `coupon_used:{code}` | Set | None | Set of userIds who used this coupon |

### 5.3 Valkey Commands

```
# Add/update item in cart
HSET cart:{userId} {productId} {quantity}

# Get full cart
HGETALL cart:{userId}

# Remove item
HDEL cart:{userId} {productId}

# Clear cart
DEL cart:{userId}

# Set cart expiry (refresh on each write)
EXPIRE cart:{userId} 604800

# Guest cart (same ops, different key prefix)
HSET cart:guest:{sessionId} {productId} {quantity}

# Merge guest cart into user cart on login
# Application logic: HGETALL guest cart, HSET each into user cart, DEL guest cart

# Coupon operations
JSON.SET coupon:{code} $ '{...coupon JSON...}'
JSON.GET coupon:{code}

# Check if user already used coupon
SISMEMBER coupon_used:{code} {userId}

# Mark coupon as used by user
SADD coupon_used:{code} {userId}

# Increment global usage counter
JSON.NUMINCRBY coupon:{code} $.usedCount 1
```

### 5.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/cart` | Yes* | Get current cart (* also works for guests via session) |
| POST | `/api/cart/items` | Yes* | Add item to cart |
| PATCH | `/api/cart/items/:productId` | Yes* | Update item quantity |
| DELETE | `/api/cart/items/:productId` | Yes* | Remove item from cart |
| DELETE | `/api/cart` | Yes* | Clear entire cart |
| POST | `/api/cart/coupon` | Yes | Apply coupon code |
| DELETE | `/api/cart/coupon` | Yes | Remove applied coupon |

#### POST `/api/cart/items`

**Request Body:**
```json
{
  "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
  "quantity": 2
}
```

**Response (200 OK):**
```json
{
  "items": [
    {
      "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "name": "Galaxy Ultra Pro 256GB",
      "quantity": 2,
      "price": 89999,
      "subtotal": 179998
    }
  ],
  "subtotal": 179998,
  "discount": 0,
  "coupon": null,
  "total": 179998
}
```

#### POST `/api/cart/coupon`

**Request Body:**
```json
{
  "code": "VALKEY10"
}
```

**Response (200 OK):**
```json
{
  "items": [...],
  "subtotal": 179998,
  "discount": 10000,
  "coupon": {
    "code": "VALKEY10",
    "type": "percentage",
    "value": 10,
    "discountAmount": 10000
  },
  "total": 169998
}
```

**Error (400 Bad Request):**
```json
{
  "error": "validation_error",
  "message": "Coupon is not valid",
  "details": { "reason": "expired" }
}
```

### 5.5 Implementation Notes

- Coupon validation checks (in order): active status, valid date range, minimum order amount, usage limit not exceeded, user has not already used it, applicable categories match cart items
- For percentage coupons, cap discount at `maxDiscount` value
- Guest cart merge strategy: if user cart already has the same product, keep the higher quantity
- Always refresh TTL on cart operations to prevent expiry during active shopping
- Return enriched cart (with product names, prices) by fetching product details for each cart item

### 5.6 Acceptance Criteria

- Cart persists across browser sessions for logged-in users
- Guest carts merge into user cart on login
- Coupons validate all rules before applying
- A user cannot use the same coupon twice
- Cart shows real-time price calculations with discount

---

## 6. Subsystem 4: Trending Products

### 6.1 Overview

Track product views, purchases, and interactions in real-time to surface trending products. Uses Valkey Sorted Sets with time-decay windows and weighted event scoring.

### 6.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `trending:global:1h` | Sorted Set | 3600s | Global trending, 1-hour window |
| `trending:global:6h` | Sorted Set | 21600s | Global trending, 6-hour window |
| `trending:global:24h` | Sorted Set | 86400s | Global trending, 24-hour window |
| `trending:category:{categoryId}:1h` | Sorted Set | 3600s | Category trending, 1-hour window |
| `trending:category:{categoryId}:24h` | Sorted Set | 86400s | Category trending, 24-hour window |
| `product_views:{date}` | Sorted Set | 86400s | Raw view events for analytics |

### 6.3 Valkey Commands

```
# Record a view event (weight: 1)
ZINCRBY trending:global:1h 1 {productId}
ZINCRBY trending:global:6h 1 {productId}
ZINCRBY trending:global:24h 1 {productId}
ZINCRBY trending:category:{categoryId}:1h 1 {productId}

# Record add-to-cart event (weight: 3)
ZINCRBY trending:global:1h 3 {productId}
ZINCRBY trending:global:24h 3 {productId}

# Record purchase event (weight: 5)
ZINCRBY trending:global:1h 5 {productId}
ZINCRBY trending:global:24h 5 {productId}

# Get top 10 trending products (descending score)
ZREVRANGE trending:global:1h 0 9 WITHSCORES

# Get top trending in a category
ZREVRANGE trending:category:{categoryId}:1h 0 9 WITHSCORES

# Expire hourly buckets (set on first write)
EXPIRE trending:global:1h 3600
```

### 6.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/trending` | No | Get global trending products |
| GET | `/api/trending/:categoryId` | No | Trending in specific category |
| POST | `/api/events/view` | No | Record product view event |
| POST | `/api/events/add-to-cart` | No | Record add-to-cart event |
| POST | `/api/events/purchase` | Yes | Record purchase event |

#### GET `/api/trending`

**Query Parameters:**
- `window` - Time window: `1h`, `6h`, `24h` (default: `1h`)
- `limit` - Number of products (default: 10, max: 50)

**Response (200 OK):**
```json
{
  "window": "1h",
  "products": [
    {
      "id": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "name": "Galaxy Ultra Pro 256GB",
      "score": 142,
      "price": { "amount": 89999, "currency": "INR" },
      "image": "/assets/products/galaxy-ultra-front.jpg"
    }
  ]
}
```

#### POST `/api/events/view`

**Request Body:**
```json
{
  "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f"
}
```

**Response (202 Accepted):**
```json
{
  "acknowledged": true
}
```

### 6.5 Implementation Notes

- Event scoring weights: view=1, addToCart=3, purchase=5
- Time windows auto-expire via TTL, ensuring stale data is cleaned up
- Set TTL on first ZINCRBY if the key does not exist (use a Lua script or check with EXISTS first)
- Enrich trending results with product details (name, price, image) before returning to client
- For the trending response, batch-fetch product details using pipelining

### 6.6 Acceptance Criteria

- Trending list updates in real-time as events arrive
- Different time windows return different results
- Scores reflect weighted interactions (purchase > add-to-cart > view)
- Stale products naturally fall off trending lists via TTL expiry

---

## 7. Subsystem 5: Ads

### 7.1 Overview

Build an ad placement and targeting system that serves relevant ads based on user context (category being viewed, search query). Supports bidding, impression/click tracking, frequency capping, and daily budget enforcement.

### 7.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `ad:{uuidv7}` | JSON | None | Ad creative with targeting rules |
| `ads:category:{categoryId}` | Sorted Set | None | Ads targeting a category (score=bid) |
| `ads:keyword:{keyword}` | Sorted Set | None | Ads targeting a keyword (score=bid) |
| `ad_impressions:{adId}:{date}` | String (counter) | 86400s | Daily impression count |
| `ad_clicks:{adId}:{date}` | String (counter) | 86400s | Daily click count |
| `ad_freq:{userId}:{adId}:{date}` | String (counter) | 86400s | Frequency cap per user per day |
| `ad_spend:{adId}:{date}` | String (counter) | 86400s | Daily spend tracking |

### 7.3 Valkey Commands

```
# Store ad creative
JSON.SET ad:{id} $ '{...ad JSON...}'

# Index ad by target categories (score = bid amount)
ZADD ads:category:{categoryId} {bidAmount} {adId}

# Index ad by keywords
ZADD ads:keyword:{keyword} {bidAmount} {adId}

# Get highest-bid ads for a category
ZREVRANGE ads:category:{categoryId} 0 4 WITHSCORES

# Track impressions
INCR ad_impressions:{adId}:{date}
EXPIRE ad_impressions:{adId}:{date} 86400

# Track clicks
INCR ad_clicks:{adId}:{date}

# Frequency cap check
INCR ad_freq:{userId}:{adId}:{date}
EXPIRE ad_freq:{userId}:{adId}:{date} 86400

# Budget check
INCRBY ad_spend:{adId}:{date} {bidAmount}
GET ad_spend:{adId}:{date}
```

### 7.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/ads` | No | Get relevant ads for context |
| POST | `/api/ads/:adId/impression` | No | Record an impression |
| POST | `/api/ads/:adId/click` | No | Record a click |
| POST | `/api/ads` | Yes (vendor) | Create a new ad |
| GET | `/api/ads/:adId/stats` | Yes (vendor) | Get ad performance stats |

#### GET `/api/ads`

**Query Parameters:**
- `context` - One of: `category`, `keyword`, `search`
- `value` - The category ID or keyword/search term
- `limit` - Number of ads (default: 3)

**Response (200 OK):**
```json
{
  "ads": [
    {
      "id": "ad:0192d4e9-6f7a-7d8e-9b0c-3d4e5f6a7b8c",
      "title": "Summer Electronics Sale",
      "imageUrl": "/assets/ads/summer-sale.jpg",
      "targetUrl": "/shop?sale=summer",
      "vendorName": "TechWorld Electronics"
    }
  ]
}
```

#### GET `/api/ads/:adId/stats`

**Response (200 OK):**
```json
{
  "adId": "ad:0192d4e9-6f7a-7d8e-9b0c-3d4e5f6a7b8c",
  "today": {
    "impressions": 1542,
    "clicks": 87,
    "ctr": 0.0564,
    "spend": 43500,
    "budget": 50000,
    "budgetRemaining": 6500
  }
}
```

### 7.5 Implementation Notes

- Ad selection algorithm: query by context, filter out budget-exhausted ads, filter by frequency cap (max 3 per user per day), return highest bidders
- On impression: check budget before counting (if spend >= dailyBudget, skip this ad)
- CTR calculation: clicks / impressions
- Use pipelining for the multi-step ad selection (fetch candidates, check budgets, check frequency caps)

### 7.6 Acceptance Criteria

- Ads are served based on relevance to current page context
- Higher bids get priority placement
- Ads stop serving when daily budget is exhausted
- Users do not see the same ad more than 3 times per session/day
- Click-through rate (CTR) is trackable

---

## 8. Subsystem 6: Full-Text Search

### 8.1 Overview

Implement product search with full-text capabilities using the Valkey Search module (FT). Support autocomplete, typo tolerance (fuzzy matching), faceted filtering, and multiple sort criteria.

### 8.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `idx:products` | Search Index | N/A | Full-text index on product JSON documents |
| `autocomplete` | Suggestion Dictionary | None | Prefix-based autocomplete suggestions |

### 8.3 Valkey Commands

```
# Create search index on product JSON documents
FT.CREATE idx:products ON JSON PREFIX 1 product:
  SCHEMA
    $.name AS name TEXT WEIGHT 5.0
    $.description AS description TEXT WEIGHT 1.0
    $.brand AS brand TEXT WEIGHT 3.0 SORTABLE
    $.tags AS tags TAG SEPARATOR ","
    $.categoryId AS categoryId TAG
    $.price.amount AS price NUMERIC SORTABLE
    $.ratings.average AS rating NUMERIC SORTABLE
    $.status AS status TAG
    $.createdAt AS createdAt TEXT SORTABLE

# Basic full-text search
FT.SEARCH idx:products "galaxy phone" LIMIT 0 20

# Search with filters (category + price range)
FT.SEARCH idx:products "@name:galaxy @categoryId:{0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c} @price:[50000 100000]"
  SORTBY price ASC
  LIMIT 0 20

# Fuzzy search (1-character edit distance)
FT.SEARCH idx:products "%%galxy%%" LIMIT 0 10

# Faceted aggregation - count by brand
FT.AGGREGATE idx:products "phone"
  GROUPBY 1 @brand
  REDUCE COUNT 0 AS count
  SORTBY 2 @count DESC

# Faceted aggregation - count by category
FT.AGGREGATE idx:products "phone"
  GROUPBY 1 @categoryId
  REDUCE COUNT 0 AS count
  SORTBY 2 @count DESC

# Autocomplete - add suggestions
FT.SUGADD autocomplete "Galaxy Ultra Pro" 100
FT.SUGADD autocomplete "Gaming Laptop" 85

# Autocomplete - get suggestions
FT.SUGGET autocomplete "gal" FUZZY MAX 5
```

### 8.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/search` | No | Search products with filters |
| GET | `/api/search/suggest` | No | Autocomplete suggestions |
| GET | `/api/search/facets` | No | Get facet counts for a query |

#### GET `/api/search`

**Query Parameters:**
- `q` - Search query text (required)
- `category` - Filter by category ID
- `brand` - Filter by brand
- `minPrice` - Minimum price
- `maxPrice` - Maximum price
- `minRating` - Minimum rating
- `sort` - One of: `relevance`, `price_asc`, `price_desc`, `rating_desc`, `newest`
- `page` - Page number (default: 1)
- `pageSize` - Results per page (default: 20)

**Response (200 OK):**
```json
{
  "query": "galaxy phone",
  "total": 47,
  "page": 1,
  "pageSize": 20,
  "results": [
    {
      "id": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "name": "Galaxy Ultra Pro 256GB",
      "description": "Flagship smartphone with 200MP camera...",
      "brand": "Samsung",
      "price": { "amount": 89999, "currency": "INR" },
      "ratings": { "average": 4.6, "count": 2341 },
      "score": 0.95
    }
  ],
  "facets": {
    "brands": [
      { "name": "Samsung", "count": 23 },
      { "name": "Apple", "count": 12 }
    ],
    "priceRanges": [
      { "range": "0-25000", "count": 5 },
      { "range": "25000-50000", "count": 12 },
      { "range": "50000-100000", "count": 18 },
      { "range": "100000+", "count": 12 }
    ],
    "categories": [
      { "id": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c", "name": "Smartphones", "count": 35 }
    ]
  }
}
```

#### GET `/api/search/suggest`

**Query Parameters:**
- `q` - Prefix text (required, min 2 chars)
- `limit` - Max suggestions (default: 5)

**Response (200 OK):**
```json
{
  "suggestions": [
    { "text": "Galaxy Ultra Pro", "score": 100 },
    { "text": "Galaxy Tab S9", "score": 85 },
    { "text": "Gaming Laptop", "score": 70 }
  ]
}
```

### 8.5 Implementation Notes

- Create the search index on application startup (idempotent - check if exists first with `FT.INFO`)
- Build the FT.SEARCH query string dynamically based on provided filters
- For facets, run FT.AGGREGATE in parallel with FT.SEARCH using pipelining
- Add product names to the autocomplete dictionary on product creation/update
- Pagination: use LIMIT offset count in FT.SEARCH (offset = (page-1) * pageSize)
- Fuzzy matching uses `%%` for 1-char Levenshtein distance, `%%%` for 2-char

### 8.6 Acceptance Criteria

- Search returns relevant results within 50ms
- Typos in queries still return useful results (fuzzy matching)
- Facets accurately reflect the filtered result set
- Autocomplete responds within 20ms
- Results can be sorted by relevance, price, rating, and date

---

## 9. Subsystem 7: Vector Similarity Search

### 9.1 Overview

Implement semantic product search using vector embeddings stored in Valkey. Users can search by meaning rather than exact keywords (e.g., "something to keep my coffee warm" finds thermoses and insulated mugs).

### 9.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `idx:product_vectors` | Vector Index | N/A | HNSW vector index on product embeddings |
| Product embeddings stored in `product:{id}` at `$.embedding` | JSON field | None | 384-dim FLOAT32 vector |

### 9.3 Valkey Commands

```
# Create vector index
FT.CREATE idx:product_vectors ON JSON PREFIX 1 product:
  SCHEMA
    $.name AS name TEXT
    $.categoryId AS categoryId TAG
    $.price.amount AS price NUMERIC
    $.embedding AS embedding VECTOR HNSW 6
      TYPE FLOAT32
      DIM 384
      DISTANCE_METRIC COSINE

# KNN search - find 10 most similar products to query vector
FT.SEARCH idx:product_vectors
  "*=>[KNN 10 @embedding $query_vec AS score]"
  PARAMS 2 query_vec "\x00\x00..."
  SORTBY score
  RETURN 4 name score price categoryId
  DIALECT 2

# Hybrid search - vector + category filter
FT.SEARCH idx:product_vectors
  "(@categoryId:{0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b})=>[KNN 10 @embedding $query_vec AS score]"
  PARAMS 2 query_vec "\x00\x00..."
  SORTBY score
  DIALECT 2

# Similar products - use product's own embedding as query
# 1. Get product embedding
JSON.GET product:{id} $.embedding
# 2. Use it as query_vec in KNN search (exclude self from results)
```

### 9.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/search/semantic` | No | Semantic search with natural language |
| GET | `/api/products/:id/similar` | No | Find similar products |
| POST | `/api/search/by-image` | No | Search by image embedding |

#### GET `/api/search/semantic`

**Query Parameters:**
- `q` - Natural language query (required)
- `category` - Optional category filter
- `minPrice` - Optional minimum price
- `maxPrice` - Optional maximum price
- `limit` - Number of results (default: 10)

**Response (200 OK):**
```json
{
  "query": "keep coffee warm",
  "results": [
    {
      "id": "product:0192d4e6-abc1-7d2e-8f3a-4b5c6d7e8f9a",
      "name": "Insulated Travel Mug 500ml",
      "score": 0.92,
      "price": { "amount": 1299, "currency": "INR" },
      "categoryId": "category:0192d4e4-1a2b-7c3d-8e4f-5a6b7c8d9e0f"
    }
  ]
}
```

#### GET `/api/products/:id/similar`

**Query Parameters:**
- `limit` - Number of results (default: 5)

**Response (200 OK):**
```json
{
  "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
  "similar": [
    {
      "id": "product:0192d4e6-3d5f-7b8c-9e0a-1b2c3d4e5f6a",
      "name": "Galaxy S24 Ultra 256GB",
      "score": 0.94,
      "price": { "amount": 79999, "currency": "INR" }
    }
  ]
}
```

### 9.5 Implementation Notes

- Embedding dimensions: 384 (compatible with sentence-transformers/all-MiniLM-L6-v2)
- Vector type: FLOAT32
- Index algorithm: HNSW (Hierarchical Navigable Small World) for approximate nearest neighbor
- HNSW parameters: M=16, EF_CONSTRUCTION=200 for good recall/speed tradeoff
- For the semantic endpoint, convert the text query to an embedding server-side before querying Valkey
- The embedding model can run as a sidecar service or use a pre-computed embedding API
- Exclude the source product from "similar products" results (filter by ID in application)
- Distance metric: COSINE (lower score = more similar)

### 9.6 Acceptance Criteria

- Semantic queries return contextually relevant results even without keyword matches
- Vector search completes within 100ms for 10K+ products
- Similar products endpoint returns genuinely related items
- Hybrid search correctly applies filters on top of vector results

---

## 10. Subsystem 8: Analytics with Prometheus

### 10.1 Overview

Instrument the application with metrics and expose them in Prometheus format. Track business KPIs and system performance using Valkey core data structures for real-time dashboards.

### 10.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `metrics:orders:count:{minute_ts}` | String (counter) | 86400s | Orders per minute |
| `metrics:revenue:{hour_ts}` | String (counter) | 604800s | Revenue per hour |
| `metrics:api_latency:{minute_ts}` | Sorted Set | 3600s | API latencies (score=ms, member=requestId) |
| `active_users:{date}:{hour}` | HyperLogLog | 86400s | Unique active users per hour |
| `metrics:gauges` | Hash | None | Current gauge values |
| `metrics:counters:http_requests:{status}:{minute_ts}` | String (counter) | 86400s | HTTP request count by status |
| `metrics:counters:valkey_commands:{minute_ts}` | String (counter) | 86400s | Valkey command count |
| `metrics:latency_histogram:{minute_ts}` | Hash | 86400s | Latency distribution buckets |

### 10.3 Valkey Commands

```
# Orders per minute
INCR metrics:orders:count:{minute_timestamp}
EXPIRE metrics:orders:count:{minute_timestamp} 86400

# Revenue per hour
INCRBY metrics:revenue:{hour_timestamp} {amount}
EXPIRE metrics:revenue:{hour_timestamp} 604800

# API latency tracking
ZADD metrics:api_latency:{minute_timestamp} {latencyMs} {requestId}
EXPIRE metrics:api_latency:{minute_timestamp} 3600

# Percentile calculation
ZCARD metrics:api_latency:{minute_timestamp}
ZRANGEBYSCORE metrics:api_latency:{minute_timestamp} -inf +inf

# Active users (HyperLogLog)
PFADD active_users:{date}:{hour} {userId}
PFCOUNT active_users:{date}:{hour}

# Gauge metrics
HSET metrics:gauges cart_abandonment_rate 0.23
HSET metrics:gauges active_sessions 1542

# HTTP request counters
INCR metrics:counters:http_requests:{statusCode}:{minute_timestamp}

# Latency histogram buckets
HINCRBY metrics:latency_histogram:{minute_timestamp} "le_10" 1
HINCRBY metrics:latency_histogram:{minute_timestamp} "le_50" 1
HINCRBY metrics:latency_histogram:{minute_timestamp} "le_100" 1
HINCRBY metrics:latency_histogram:{minute_timestamp} "le_500" 1
HINCRBY metrics:latency_histogram:{minute_timestamp} "le_inf" 1
EXPIRE metrics:latency_histogram:{minute_timestamp} 86400
```

### 10.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/metrics` | No | Prometheus exposition format |
| GET | `/api/analytics/dashboard` | Yes (admin) | Real-time dashboard data |
| GET | `/api/analytics/revenue` | Yes (admin) | Revenue over time |
| GET | `/api/analytics/orders` | Yes (admin) | Order count over time |
| GET | `/api/analytics/active-users` | Yes (admin) | Unique active users |

#### GET `/metrics`

**Response (200 OK, Content-Type: text/plain):**
```
# HELP http_requests_total Total HTTP requests
# TYPE http_requests_total counter
http_requests_total{method="GET",status="200"} 1542
http_requests_total{method="POST",status="201"} 312
http_requests_total{method="POST",status="400"} 23

# HELP http_request_duration_seconds HTTP request latency
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{le="0.01"} 800
http_request_duration_seconds_bucket{le="0.05"} 1200
http_request_duration_seconds_bucket{le="0.1"} 1400
http_request_duration_seconds_bucket{le="0.5"} 1520
http_request_duration_seconds_bucket{le="+Inf"} 1542
http_request_duration_seconds_sum 68.5
http_request_duration_seconds_count 1542

# HELP active_users_total Current unique active users
# TYPE active_users_total gauge
active_users_total 1542

# HELP orders_total Total orders processed
# TYPE orders_total counter
orders_total 312

# HELP revenue_total_inr Total revenue in INR paise
# TYPE revenue_total_inr counter
revenue_total_inr 31293588
```

#### GET `/api/analytics/dashboard`

**Response (200 OK):**
```json
{
  "realtime": {
    "activeUsers": 1542,
    "ordersLastHour": 87,
    "revenueLastHour": 7821543,
    "cartAbandonmentRate": 0.23,
    "avgResponseTime": 45
  },
  "latency": {
    "p50": 12,
    "p95": 85,
    "p99": 210
  }
}
```

#### GET `/api/analytics/revenue`

**Query Parameters:**
- `from` - Start timestamp (ISO 8601)
- `to` - End timestamp (ISO 8601)
- `interval` - Bucket size: `1m`, `5m`, `1h`, `1d` (default: `1h`)

**Response (200 OK):**
```json
{
  "from": "2025-05-22T00:00:00Z",
  "to": "2025-05-22T23:59:59Z",
  "interval": "1h",
  "data": [
    { "timestamp": "2025-05-22T00:00:00Z", "revenue": 4521000 },
    { "timestamp": "2025-05-22T01:00:00Z", "revenue": 3210000 }
  ]
}
```

### 10.5 Implementation Notes

- Use middleware to automatically record request latency and status code counters
- Compute percentiles from sorted sets: p50 = element at index count*0.5, p95 = count*0.95
- For the Prometheus endpoint, iterate over recent time buckets and format as exposition text
- Histogram bucket boundaries: 10ms, 50ms, 100ms, 500ms, +Inf
- Use PFMERGE to combine hourly HyperLogLogs for daily unique counts
- Time-bucketed keys auto-expire, preventing unbounded memory growth

### 10.6 Acceptance Criteria

- Prometheus can scrape the `/metrics` endpoint successfully
- Metrics are bucketed by time with automatic TTL-based cleanup
- Dashboard shows real-time updates (< 5 second delay)
- At least 5 business metrics and 3 system metrics are tracked
- Latency percentiles (p50, p95, p99) are calculable from stored data

---

## 11. Subsystem 9: Observability with OpenSearch

### 11.1 Overview

Implement structured logging, distributed tracing, and error tracking. Use Valkey Streams as a buffer before forwarding logs to OpenSearch, preventing log loss during outages.

### 11.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `logs:app` | Stream | MAXLEN ~100000 | Application log buffer |
| `errors:24h` | Sorted Set | 86400s | Error frequency aggregation |
| `trace:{traceId}` | JSON | 3600s | Distributed trace data |

### 11.3 Valkey Commands

```
# Buffer logs in a Stream
XADD logs:app * level "error" service "cart-service" traceId "trc_abc123"
  message "Failed to apply coupon" userId "user:0192d4e0-..."
  timestamp "2025-05-22T09:15:00Z" stack "Error: Invalid coupon..."

# Create consumer group for reliable processing
XGROUP CREATE logs:app log-forwarder $ MKSTREAM

# Read logs (consumer group - block for new entries)
XREADGROUP GROUP log-forwarder worker-1 COUNT 100 BLOCK 5000 STREAMS logs:app >

# Acknowledge processed logs
XACK logs:app log-forwarder {messageId}

# Trim old logs (approximate cap)
XTRIM logs:app MAXLEN ~ 100000

# Error aggregation (sorted set, score = count)
ZINCRBY errors:24h 1 "cart-service:InvalidCoupon"
EXPIRE errors:24h 86400

# Store trace data
JSON.SET trace:{traceId} $ '{
  "traceId": "trc_abc123",
  "spans": [
    {"service": "api-gateway", "operation": "POST /cart/coupon", "duration": 45},
    {"service": "cart-service", "operation": "validateCoupon", "duration": 12},
    {"service": "valkey", "operation": "JSON.GET coupon:VALKEY10", "duration": 2}
  ],
  "totalDuration": 45,
  "status": "error"
}'
EXPIRE trace:{traceId} 3600
```

### 11.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/observability/logs` | Yes (admin) | Query recent logs |
| GET | `/api/observability/traces/:traceId` | Yes (admin) | Get full trace |
| GET | `/api/observability/errors` | Yes (admin) | Top errors (last 24h) |
| GET | `/api/observability/health` | No | Service health status |

#### GET `/api/observability/logs`

**Query Parameters:**
- `level` - Filter by level: `error`, `warn`, `info`, `debug`
- `service` - Filter by service name
- `traceId` - Filter by trace ID
- `limit` - Number of entries (default: 50, max: 200)

**Response (200 OK):**
```json
{
  "logs": [
    {
      "id": "1716372600000-0",
      "level": "error",
      "service": "cart-service",
      "traceId": "trc_abc123",
      "message": "Failed to apply coupon",
      "userId": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
      "timestamp": "2025-05-22T09:15:00Z"
    }
  ]
}
```

#### GET `/api/observability/errors`

**Response (200 OK):**
```json
{
  "errors": [
    { "key": "cart-service:InvalidCoupon", "count": 142 },
    { "key": "auth-service:SessionExpired", "count": 89 },
    { "key": "checkout-service:InsufficientInventory", "count": 34 }
  ]
}
```

#### GET `/api/observability/health`

**Response (200 OK):**
```json
{
  "status": "healthy",
  "uptime": 86400,
  "valkey": { "status": "connected", "latency": 1 },
  "memory": { "used": 128000000, "total": 512000000 },
  "version": "1.0.0"
}
```

### 11.5 Implementation Notes

- Assign a unique trace ID (format: `trc_{uuid}`) to every incoming request via middleware
- Set `X-Trace-Id` response header on every response
- The log forwarder runs as a background worker (setInterval or separate process)
- Consumer groups ensure at-least-once delivery to OpenSearch
- Use XPENDING to find stuck messages and re-process them
- Structured log format: JSON with mandatory fields (level, service, traceId, message, timestamp)

### 11.6 Acceptance Criteria

- All API requests have a unique trace ID in response headers (`X-Trace-Id`)
- Logs are buffered in Valkey Streams and forwarded to OpenSearch
- No logs are lost during brief OpenSearch outages (stream acts as buffer)
- Errors are aggregated and ranked by frequency
- Trace data shows the full request lifecycle

---

## 12. Subsystem 10: Checkout with Inventory Tracking

### 12.1 Overview

Implement a checkout flow with atomic inventory reservation, payment processing, and order creation. Uses Lua scripts to prevent overselling and TTL-based auto-release for abandoned checkouts. Idempotency keys prevent duplicate orders.

### 12.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `reservation:{orderId}:{productId}` | String | 600s (10min) | Inventory reservation (value=quantity) |
| `idempotency:{key}` | String | 86400s | Idempotency key (value=orderId) |
| `order:{uuidv7}` | JSON | None | Order document |
| `user_orders:{userId}` | Sorted Set | None | Order history (score=timestamp) |

### 12.3 Valkey Commands

```
# Atomic inventory check-and-reserve (Lua script)
EVAL "
  local current = tonumber(redis.call('JSON.GET', KEYS[1], '$.inventory.quantity'))
  local reserved = tonumber(redis.call('JSON.GET', KEYS[1], '$.inventory.reserved'))
  local available = current - reserved
  if available >= tonumber(ARGV[1]) then
    redis.call('JSON.NUMINCRBY', KEYS[1], '$.inventory.reserved', ARGV[1])
    return 1
  end
  return 0
" 1 {productId} {quantity}

# Set reservation TTL (auto-release after 10 minutes)
SET reservation:{orderId}:{productId} {quantity} EX 600

# Idempotency check
SET idempotency:{key} {orderId} NX EX 86400

# On successful payment - commit inventory
JSON.NUMINCRBY {productId} $.inventory.quantity -{quantity}
JSON.NUMINCRBY {productId} $.inventory.reserved -{quantity}
DEL reservation:{orderId}:{productId}

# Create order document
JSON.SET order:{id} $ '{...order JSON...}'

# Add to user's order history
ZADD user_orders:{userId} {timestamp} {orderId}

# On cancellation - release reservation
JSON.NUMINCRBY {productId} $.inventory.reserved -{quantity}
DEL reservation:{orderId}:{productId}
```

### 12.4 Lua Script: Inventory Reservation

```lua
-- inventoryReserve.lua
-- KEYS[1] = product key (e.g., "product:0192d4e6-...")
-- ARGV[1] = quantity to reserve
-- Returns: 1 if reserved successfully, 0 if insufficient stock

local productKey = KEYS[1]
local requestedQty = tonumber(ARGV[1])

-- Get current inventory values
local currentStr = redis.call('JSON.GET', productKey, '$.inventory.quantity')
local reservedStr = redis.call('JSON.GET', productKey, '$.inventory.reserved')

-- Parse JSON array response (JSON.GET returns "[value]")
local current = tonumber(string.match(currentStr, '%d+'))
local reserved = tonumber(string.match(reservedStr, '%d+'))

local available = current - reserved

if available >= requestedQty then
  redis.call('JSON.NUMINCRBY', productKey, '$.inventory.reserved', requestedQty)
  return 1
end

return 0
```

### 12.5 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| POST | `/api/checkout/start` | Yes | Reserve inventory, create pending order |
| POST | `/api/checkout/payment` | Yes | Process payment |
| POST | `/api/checkout/confirm` | Yes | Confirm order after payment |
| POST | `/api/checkout/cancel` | Yes | Cancel and release inventory |
| GET | `/api/orders` | Yes | User's order history |
| GET | `/api/orders/:id` | Yes | Order details |

#### POST `/api/checkout/start`

**Request Body:**
```json
{
  "items": [
    { "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f", "quantity": 1 }
  ],
  "shippingAddressId": "addr:0192d4e1-a2c8-7d4b-8f3e-1a9b5c7d2e4f",
  "couponCode": "VALKEY10",
  "idempotencyKey": "checkout_abc123"
}
```

**Response (201 Created):**
```json
{
  "orderId": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
  "status": "pending",
  "items": [
    {
      "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "name": "Galaxy Ultra Pro 256GB",
      "quantity": 1,
      "price": 89999,
      "reserved": true
    }
  ],
  "subtotal": 89999,
  "discount": 5000,
  "tax": 15300,
  "shipping": 0,
  "total": 100299,
  "expiresAt": "2025-05-22T09:25:00Z"
}
```

**Error (409 Conflict - insufficient stock):**
```json
{
  "error": "conflict",
  "message": "Insufficient inventory",
  "details": {
    "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
    "requested": 2,
    "available": 1
  }
}
```

#### POST `/api/checkout/confirm`

**Request Body:**
```json
{
  "orderId": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
  "paymentMethod": "upi",
  "transactionId": "txn_abc123"
}
```

**Response (200 OK):**
```json
{
  "orderId": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
  "status": "confirmed",
  "trackingId": "DEL-HYD-98765",
  "estimatedDelivery": "2025-05-25T18:00:00Z"
}
```

#### GET `/api/orders`

**Query Parameters:**
- `page` - Page number (default: 1)
- `pageSize` - Results per page (default: 10)

**Response (200 OK):**
```json
{
  "orders": [
    {
      "id": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
      "status": "confirmed",
      "total": 100299,
      "itemCount": 1,
      "createdAt": "2025-05-22T09:15:00Z"
    }
  ],
  "total": 15,
  "page": 1,
  "pageSize": 10
}
```

### 12.6 Implementation Notes

- The reservation Lua script is atomic - no race conditions between check and increment
- Use keyspace notifications (or a background job) to detect expired reservations and log them
- Idempotency key prevents duplicate orders from double-clicks: if the key already exists, return the existing order
- Order state machine: pending -> confirmed -> shipped -> delivered (or pending -> cancelled)
- Calculate tax as a percentage of subtotal (e.g., 18% GST)
- On cancellation, release reservation AND update order status to "cancelled"

### 12.7 Acceptance Criteria

- Inventory never goes negative even under concurrent checkouts
- Abandoned reservations auto-release after 10 minutes
- Duplicate payment submissions are safely rejected via idempotency keys
- Order is only created after successful payment confirmation
- Full order history is queryable per user

---

## 13. Subsystem 11: Delivery with Geolocation

### 13.1 Overview

Implement delivery tracking with real-time geolocation updates using Valkey Geospatial commands. Support proximity queries for warehouse and driver assignment, ETA calculations, and serviceability checks.

### 13.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `warehouses` | Geo Set | None | Warehouse locations (lng, lat, name) |
| `delivery_agents` | Geo Set | None | Live agent positions (updated every 10s) |
| `delivery:{trackingId}` | JSON | None | Delivery tracking document |
| `delivery:location:{trackingId}` | Pub/Sub Channel | N/A | Real-time location updates |

### 13.3 Valkey Commands

```
# Store warehouse locations
GEOADD warehouses 78.4347 17.4156 "HYD-WH-01"
GEOADD warehouses 78.3772 17.4435 "HYD-WH-02"
GEOADD warehouses 78.4867 17.3850 "HYD-WH-03"

# Store/update delivery agent location (every 10s)
GEOADD delivery_agents 78.4100 17.4300 "agent_raj_001"

# Find nearest warehouse to customer (within 15km)
GEOSEARCH warehouses FROMLONLAT 78.4347 17.4156 BYRADIUS 15 km ASC COUNT 3

# Find nearest delivery agent to warehouse
GEOSEARCH delivery_agents FROMLONLAT 78.4347 17.4156 BYRADIUS 5 km ASC COUNT 1

# Get distance between two points
GEODIST delivery_agents "agent_raj_001" "customer_loc" km

# Store delivery tracking document
JSON.SET delivery:{trackingId} $ '{...delivery JSON...}'

# Update current location in tracking doc
JSON.SET delivery:{trackingId} $.currentLocation '{"lat": 17.4250, "lng": 78.4150}'

# Publish real-time location update (for SSE/WebSocket)
PUBLISH delivery:location:{trackingId} '{"lat": 17.4250, "lng": 78.4150, "eta": "11:25"}'
```

### 13.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/delivery/:trackingId` | Yes | Get delivery status and location |
| GET | `/api/delivery/:trackingId/track` | Yes | SSE stream for real-time updates |
| POST | `/api/delivery/:trackingId/location` | Yes (agent) | Agent pushes location update |
| GET | `/api/delivery/check-serviceability` | No | Check if address is serviceable |
| GET | `/api/delivery/eta` | No | Estimate delivery time |

#### GET `/api/delivery/:trackingId`

**Response (200 OK):**
```json
{
  "trackingId": "DEL-HYD-98765",
  "orderId": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
  "agentId": "agent_raj_001",
  "agentName": "Raj Kumar",
  "status": "in_transit",
  "currentLocation": { "lat": 17.4250, "lng": 78.4150 },
  "pickupLocation": { "lat": 17.4156, "lng": 78.4347 },
  "dropLocation": { "lat": 17.4300, "lng": 78.4100 },
  "estimatedArrival": "2025-05-22T11:30:00Z",
  "history": [
    { "status": "picked_up", "timestamp": "2025-05-22T10:00:00Z" },
    { "status": "in_transit", "timestamp": "2025-05-22T10:15:00Z" }
  ]
}
```

#### GET `/api/delivery/:trackingId/track` (SSE)

**Response (200 OK, Content-Type: text/event-stream):**
```
data: {"lat": 17.4250, "lng": 78.4150, "eta": "2025-05-22T11:30:00Z", "status": "in_transit"}

data: {"lat": 17.4260, "lng": 78.4140, "eta": "2025-05-22T11:28:00Z", "status": "in_transit"}
```

#### GET `/api/delivery/check-serviceability`

**Query Parameters:**
- `lat` - Latitude
- `lng` - Longitude

**Response (200 OK):**
```json
{
  "serviceable": true,
  "nearestWarehouse": "HYD-WH-01",
  "distance": 3.2,
  "estimatedDeliveryTime": "2-3 hours"
}
```

#### GET `/api/delivery/eta`

**Query Parameters:**
- `fromLat`, `fromLng` - Origin coordinates
- `toLat`, `toLng` - Destination coordinates

**Response (200 OK):**
```json
{
  "distance": 5.4,
  "unit": "km",
  "estimatedMinutes": 25,
  "estimatedArrival": "2025-05-22T11:30:00Z"
}
```

### 13.5 Implementation Notes

- ETA calculation: distance (km) / average speed (20 km/h for city delivery) = time in hours
- Serviceability check: if nearest warehouse is within 15km, address is serviceable
- SSE endpoint: subscribe to Pub/Sub channel and forward messages to client
- Agent location update flow: POST updates GEOADD + JSON.SET + PUBLISH (atomic pipeline)
- Store delivery history as a JSON array, append new entries with JSON.ARRAPPEND
- Use GEOSEARCH with BYRADIUS for proximity queries, BYBOX for rectangular zones

### 13.6 Acceptance Criteria

- Delivery location updates in real-time on the frontend map
- Nearest warehouse selection is correct based on customer location
- ETA updates as delivery agent moves
- Non-serviceable areas are correctly rejected
- Location history is preserved for the full delivery lifecycle

---

## 14. Subsystem 12: Rate Limiting

### 14.1 Overview

Implement API rate limiting to protect services from abuse. Support multiple strategies (fixed window, sliding window, token bucket) with per-user and per-endpoint limits. Anonymous users get stricter limits.

### 14.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `ratelimit:{userId}:{endpoint}:{window}` | String (counter) | 60s | Fixed window counter |
| `ratelimit:sliding:{userId}:{endpoint}` | Sorted Set | dynamic | Sliding window log |
| `ratelimit:bucket:{userId}:{endpoint}` | Hash | dynamic | Token bucket state |
| `ratelimit:ip:{clientIp}:{endpoint}:{minute}` | String (counter) | 60s | IP-based for anonymous |

### 14.3 Rate Limit Configuration

```json
{
  "endpoints": {
    "/api/search": { "anonymous": 20, "authenticated": 60, "window": 60 },
    "/api/checkout/start": { "anonymous": 0, "authenticated": 5, "window": 60 },
    "/api/auth/login": { "anonymous": 5, "authenticated": 5, "window": 900 },
    "/api/products": { "anonymous": 30, "authenticated": 100, "window": 60 },
    "/api/cart/*": { "anonymous": 10, "authenticated": 30, "window": 60 },
    "default": { "anonymous": 30, "authenticated": 100, "window": 60 }
  }
}
```

### 14.4 Valkey Commands

```
# Fixed Window
INCR ratelimit:{userId}:{endpoint}:{windowTimestamp}
EXPIRE ratelimit:{userId}:{endpoint}:{windowTimestamp} {windowSeconds}

# Sliding Window Log
ZADD ratelimit:sliding:{userId}:{endpoint} {timestamp} {requestId}
ZREMRANGEBYSCORE ratelimit:sliding:{userId}:{endpoint} 0 {timestamp - windowSize}
ZCARD ratelimit:sliding:{userId}:{endpoint}
EXPIRE ratelimit:sliding:{userId}:{endpoint} {windowSize * 2}

# Token Bucket (Lua script)
EVAL "..." 1 ratelimit:bucket:{userId}:{endpoint} {now} {rate} {capacity} 1
```

### 14.5 Lua Script: Token Bucket

```lua
-- tokenBucket.lua
-- KEYS[1] = bucket key
-- ARGV[1] = current timestamp (seconds)
-- ARGV[2] = refill rate (tokens per second)
-- ARGV[3] = bucket capacity (max tokens)
-- ARGV[4] = tokens requested
-- Returns: {allowed (0/1), remaining_tokens}

local key = KEYS[1]
local now = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1]) or capacity
local last_refill = tonumber(bucket[2]) or now

-- Calculate refill
local elapsed = now - last_refill
local refill = math.floor(elapsed * rate)
tokens = math.min(capacity, tokens + refill)

if tokens >= requested then
  tokens = tokens - requested
  redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
  redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
  return {1, tokens}
end

return {0, tokens}
```

### 14.6 Lua Script: Sliding Window

```lua
-- slidingWindow.lua
-- KEYS[1] = sorted set key
-- ARGV[1] = current timestamp (ms)
-- ARGV[2] = window size (ms)
-- ARGV[3] = max requests allowed
-- ARGV[4] = request ID (unique member)
-- Returns: {allowed (0/1), current_count}

local key = KEYS[1]
local now = tonumber(ARGV[1])
local windowSize = tonumber(ARGV[2])
local maxRequests = tonumber(ARGV[3])
local requestId = ARGV[4]

-- Remove expired entries
redis.call('ZREMRANGEBYSCORE', key, 0, now - windowSize)

-- Count current entries
local count = redis.call('ZCARD', key)

if count < maxRequests then
  redis.call('ZADD', key, now, requestId)
  redis.call('EXPIRE', key, math.ceil(windowSize / 1000) + 1)
  return {1, maxRequests - count - 1}
end

return {0, 0}
```

### 14.7 API Response Headers

All rate-limited responses include these headers:

```
X-RateLimit-Limit: 60
X-RateLimit-Remaining: 45
X-RateLimit-Reset: 1716372660
```

When limit is exceeded (429 Too Many Requests):

```
HTTP/1.1 429 Too Many Requests
X-RateLimit-Limit: 60
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1716372660
Retry-After: 45
Content-Type: application/json

{
  "error": "rate_limit_exceeded",
  "message": "Too many requests. Try again in 45 seconds.",
  "details": {
    "limit": 60,
    "window": 60,
    "retryAfter": 45
  }
}
```

### 14.8 Implementation Notes

- Default strategy: sliding window (best balance of accuracy and performance)
- Token bucket for burst-tolerant endpoints (e.g., search)
- Fixed window for simplicity where edge bursts are acceptable (e.g., login)
- For anonymous users, identify by IP address (`X-Forwarded-For` or `req.ip`)
- Middleware checks rate limit before processing request (early rejection)
- Pipeline the rate limit check for minimal latency (target: < 2ms added)

### 14.9 Acceptance Criteria

- Rate limits are enforced per user and per endpoint
- Anonymous users have stricter limits than authenticated users
- Response headers accurately reflect remaining quota
- 429 responses include actionable retry information
- Rate limiting does not add more than 2ms latency to requests

---

## 15. Subsystem 13: Real-time Recommendations

### 15.1 Overview

Build a recommendation engine using collaborative filtering, browsing history, and category affinity. Recommendations update in real-time as new interactions occur. Uses Valkey Sorted Sets for scoring and ZUNIONSTORE for blending multiple signals.

### 15.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `user_history:{userId}` | List | None | Recently viewed products (capped at 50) |
| `copurchase:{productId}` | Sorted Set | None | Co-purchase matrix (member=productId, score=count) |
| `user_affinity:{userId}` | Sorted Set | None | Category affinity scores |
| `user_purchased:{userId}` | Set | None | Products the user has bought |
| `recommendations:{userId}` | Sorted Set | 300s | Computed recommendations (blended) |
| `session_history:{sessionId}` | List | 1800s | Anonymous session browsing history |

### 15.3 Valkey Commands

```
# Track recently viewed (capped list, newest first)
LPUSH user_history:{userId} {productId}
LTRIM user_history:{userId} 0 49

# Co-purchase matrix - when user buys A and B together
ZINCRBY copurchase:{productA} 1 {productB}
ZINCRBY copurchase:{productB} 1 {productA}

# Get top co-purchased products
ZREVRANGE copurchase:{productId} 0 9 WITHSCORES

# Category affinity tracking
ZINCRBY user_affinity:{userId} 1 {categoryId}   # on view
ZINCRBY user_affinity:{userId} 3 {categoryId}   # on add-to-cart
ZINCRBY user_affinity:{userId} 5 {categoryId}   # on purchase

# Get user's top categories
ZREVRANGE user_affinity:{userId} 0 4 WITHSCORES

# Personalized recommendations (blended scoring)
ZUNIONSTORE recommendations:{userId} 3
  user_affinity:{userId}
  trending:global:24h
  copurchase:{lastViewedProduct}
  WEIGHTS 3 1 2

# Exclude already purchased
SDIFF recommendations:{userId} user_purchased:{userId}

# Session-based (anonymous)
LPUSH session_history:{sessionId} {productId}
EXPIRE session_history:{sessionId} 1800
```

### 15.4 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| GET | `/api/recommendations/personalized` | Yes | Personalized product feed |
| GET | `/api/recommendations/similar/:productId` | No | "Customers also bought" |
| GET | `/api/recommendations/recently-viewed` | Yes* | User's browsing history |
| GET | `/api/recommendations/trending-for-you` | Yes | Trending in preferred categories |
| POST | `/api/recommendations/events` | No | Record interaction event |

#### GET `/api/recommendations/personalized`

**Query Parameters:**
- `limit` - Number of recommendations (default: 10)

**Response (200 OK):**
```json
{
  "recommendations": [
    {
      "id": "product:0192d4e6-3d5f-7b8c-9e0a-1b2c3d4e5f6a",
      "name": "Wireless Earbuds Pro",
      "price": { "amount": 4999, "currency": "INR" },
      "reason": "Based on your interest in Electronics",
      "score": 12.5
    }
  ]
}
```

#### GET `/api/recommendations/similar/:productId`

**Query Parameters:**
- `limit` - Number of results (default: 5)

**Response (200 OK):**
```json
{
  "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
  "similar": [
    {
      "id": "product:0192d4e6-4e6a-7c9d-8f1b-2c3d4e5f6a7b",
      "name": "Phone Protective Case",
      "price": { "amount": 999, "currency": "INR" },
      "copurchaseScore": 47
    }
  ]
}
```

#### POST `/api/recommendations/events`

**Request Body:**
```json
{
  "type": "view",
  "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
  "categoryId": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c"
}
```

**Response (202 Accepted):**
```json
{
  "acknowledged": true
}
```

### 15.5 Implementation Notes

- Affinity weights: view=1, addToCart=3, purchase=5 (same as trending)
- ZUNIONSTORE blending weights: affinity=3, trending=1, copurchase=2
- For diversity, limit results from any single category to 40% of total
- "Reason" field: map the highest-weighted signal source to a human-readable explanation
- Cold start: for new users with no history, fall back to global trending
- Recompute personalized recommendations on each request (or cache for 5 minutes)
- Co-purchase updates happen asynchronously after order confirmation

### 15.6 Acceptance Criteria

- Recommendations are personalized based on actual user behavior
- New interactions immediately influence recommendations
- "Bought together" suggestions are based on real co-purchase data
- Anonymous users get session-based recommendations
- Already-purchased items are excluded from suggestions

---

## 16. Subsystem 14: Agentic Search

### 16.1 Overview

Build an AI-powered search experience that understands natural language queries, maintains conversation context across multiple turns, and performs multi-step reasoning. Combines full-text search, vector search, and structured filters into an intelligent agent with tool-use capabilities.

### 16.2 Data Models and Key Patterns

| Key Pattern | Type | TTL | Description |
|-------------|------|-----|-------------|
| `conversation:{sessionId}` | JSON | 1800s (30min) | Conversation context and history |
| `agent_cache:{queryHash}` | String | 300s | Cached search results |
| `user_preferences:{userId}` | JSON | None | Long-term user preferences |

### 16.3 Valkey Commands

```
# Store conversation context
JSON.SET conversation:{sessionId} $ '{
  "sessionId": "sess_abc123",
  "userId": "user:0192d4e0-...",
  "turns": [...],
  "context": {
    "intent": "gift_search",
    "recipient": "nephew",
    "age": 10,
    "interests": ["science"],
    "budget": null
  }
}'
EXPIRE conversation:{sessionId} 1800

# Update conversation - append new turn
JSON.ARRAPPEND conversation:{sessionId} $.turns '{...new turn...}'

# Update extracted context
JSON.SET conversation:{sessionId} $.context '{"intent": "gift_search", ...}'

# Cache expensive search results
SET agent_cache:{queryHash} '{...results JSON...}' EX 300

# Store long-term user preferences
JSON.SET user_preferences:{userId} $ '{
  "pricePreference": "mid-range",
  "favoriteCategories": [...],
  "brandPreferences": ["Samsung", "Sony"],
  "avoidCategories": [...]
}'

# Get conversation for context continuity
JSON.GET conversation:{sessionId}
```

### 16.4 Agent Tools

The agent has access to these internal tools for multi-step reasoning:

| Tool | Description | Parameters |
|------|-------------|-----------|
| `search_products` | Keyword search with filters | query, categories[], tags[], minPrice, maxPrice, minRating |
| `semantic_search` | Vector similarity search | naturalLanguageQuery, limit |
| `get_product_details` | Full product with reviews | productId |
| `check_availability` | Stock and delivery check | productId, postalCode |
| `find_similar` | Similar product lookup | productId, limit |
| `ask_clarification` | Ask user a question | question, options[] |

### 16.5 API Endpoints

| Method | Path | Auth Required | Description |
|--------|------|---------------|-------------|
| POST | `/api/agent/search` | No | Send natural language query |
| GET | `/api/agent/conversation/:sessionId` | No | Get conversation history |
| POST | `/api/agent/feedback` | No | User feedback on results |

#### POST `/api/agent/search`

**Request Body:**
```json
{
  "sessionId": "sess_abc123",
  "message": "I need a birthday gift for my 10-year-old nephew who likes science"
}
```

**Response (200 OK):**
```json
{
  "sessionId": "sess_abc123",
  "response": "Here are some great science gifts for a 10-year-old! I focused on educational toys and experiment kits:",
  "results": [
    {
      "productId": "product:0192d4e6-5f7b-7d0e-8a2c-3d4e5f6a7b8c",
      "name": "National Geographic Science Kit",
      "price": 2499,
      "reason": "Highly rated science experiment kit designed for ages 8-12"
    },
    {
      "productId": "product:0192d4e6-6a8c-7e1f-9b3d-4e5f6a7b8c9d",
      "name": "Kids Starter Telescope",
      "price": 3999,
      "reason": "Perfect for a budding astronomer, includes star chart"
    }
  ],
  "followUp": "Would you like me to filter by a specific budget, or show options in a particular science area (chemistry, astronomy, robotics)?",
  "context": {
    "intent": "gift_search",
    "refinements_available": true
  }
}
```

**Follow-up request (referencing previous context):**
```json
{
  "sessionId": "sess_abc123",
  "message": "show me cheaper options under 2000"
}
```

**Follow-up response:**
```json
{
  "sessionId": "sess_abc123",
  "response": "Here are science gifts under Rs 2000:",
  "results": [
    {
      "productId": "product:0192d4e6-7b9d-7f2a-8c4e-5f6a7b8c9d0e",
      "name": "Chemistry Lab Starter Set",
      "price": 1499,
      "reason": "Educational chemistry set for ages 8+, under your budget of Rs 2000"
    }
  ],
  "followUp": "Would you like to see more options, or shall I check availability for any of these?",
  "context": {
    "intent": "gift_search",
    "budget": 2000,
    "refinements_available": true
  }
}
```

#### POST `/api/agent/feedback`

**Request Body:**
```json
{
  "sessionId": "sess_abc123",
  "productId": "product:0192d4e6-5f7b-7d0e-8a2c-3d4e5f6a7b8c",
  "feedback": "thumbs_up"
}
```

**Response (200 OK):**
```json
{
  "acknowledged": true
}
```

### 16.6 Implementation Notes

- NLU parsing: extract intent, entities (recipient, age, interests, budget) from natural language
- Context resolution: "cheaper options" references the previous search results and adds a price filter
- Agent loop: parse query -> select tools -> execute searches -> rank results -> generate response
- Cache frequently-asked queries (hash the normalized query for cache key)
- Conversation TTL: 30 minutes of inactivity, then context is lost
- For the MVP, NLU can be rule-based (regex patterns for common intents); LLM integration is optional
- Feedback events feed into the recommendation system (positive feedback = affinity signal)
- Response time target: under 3 seconds for the full agent pipeline

### 16.7 Acceptance Criteria

- Agent correctly interprets natural language queries into search parameters
- Conversation context is maintained across multiple turns
- "Show me cheaper options" correctly references the previous search
- Agent uses multiple tools in sequence when needed
- Results include explanations relevant to the user's stated needs
- Response time is under 3 seconds for the full agent pipeline

---

## 17. Data Contracts

All entities use UUIDv7 IDs with domain prefixes. The following JSON structures define the shared data contracts between frontend and backend.

### 17.1 Users

```json
{
  "id": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
  "email": "priya.sharma@example.com",
  "passwordHash": "$2b$12$LJ3m4x...",
  "firstName": "Priya",
  "lastName": "Sharma",
  "phone": "+91-9876543210",
  "avatar": "/assets/avatars/priya.jpg",
  "role": "customer",
  "addresses": [
    {
      "id": "addr:0192d4e1-a2c8-7d4b-8f3e-1a9b5c7d2e4f",
      "label": "Home",
      "street": "42 MG Road, Banjara Hills",
      "city": "Hyderabad",
      "state": "Telangana",
      "postalCode": "500034",
      "country": "IN",
      "lat": 17.4156,
      "lng": 78.4347,
      "isDefault": true
    }
  ],
  "preferences": {
    "currency": "INR",
    "language": "en",
    "notifications": true
  },
  "createdAt": "2025-01-15T10:30:00Z",
  "lastLoginAt": "2025-05-20T14:22:00Z"
}
```

**Note:** `passwordHash` is never returned in API responses. It is stored internally only.

### 17.2 Categories

```json
[
  {
    "id": "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
    "name": "Electronics",
    "slug": "electronics",
    "icon": "desktop",
    "parentId": null,
    "children": [
      "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c",
      "category:0192d4e2-4c8d-7a2e-9f1b-3d5c7e8a0b4f",
      "category:0192d4e2-5d9e-7b3f-8a2c-4e6d1f9b0c5a",
      "category:0192d4e2-6eaf-7c4a-9b3d-5f7e2a0c1d6b"
    ]
  },
  {
    "id": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c",
    "name": "Smartphones",
    "slug": "smartphones",
    "icon": "device-mobile",
    "parentId": "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
    "children": []
  },
  {
    "id": "category:0192d4e3-7b1c-7d4e-8a2f-9c3b5d6e0f1a",
    "name": "Fashion",
    "slug": "fashion",
    "icon": "t-shirt",
    "parentId": null,
    "children": [
      "category:0192d4e3-8c2d-7e5f-9b3a-0d4c6e7f1a2b",
      "category:0192d4e3-9d3e-7f6a-8c4b-1e5d7f0a2b3c",
      "category:0192d4e3-ae4f-7a7b-9d5c-2f6e8a1b3c4d"
    ]
  },
  {
    "id": "category:0192d4e4-1a2b-7c3d-8e4f-5a6b7c8d9e0f",
    "name": "Home & Kitchen",
    "slug": "home-kitchen",
    "icon": "house",
    "parentId": null,
    "children": [
      "category:0192d4e4-2b3c-7d4e-9f5a-6b7c8d9e0f1a",
      "category:0192d4e4-3c4d-7e5f-8a6b-7c8d9e0f1a2b",
      "category:0192d4e4-4d5e-7f6a-9b7c-8d9e0f1a2b3c"
    ]
  },
  {
    "id": "category:0192d4e5-5e6f-7a7b-8c8d-9e0f1a2b3c4d",
    "name": "Sports & Outdoors",
    "slug": "sports-outdoors",
    "icon": "basketball",
    "parentId": null,
    "children": [
      "category:0192d4e5-6f7a-7b8c-9d9e-0f1a2b3c4d5e",
      "category:0192d4e5-7a8b-7c9d-8e0f-1a2b3c4d5e6f",
      "category:0192d4e5-8b9c-7d0e-9f1a-2b3c4d5e6f7a"
    ]
  }
]
```

### 17.3 Products

```json
{
  "id": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
  "sku": "ELEC-PHN-SAM-001",
  "name": "Galaxy Ultra Pro 256GB",
  "slug": "galaxy-ultra-pro-256gb",
  "description": "Flagship smartphone with 200MP camera, 6.8\" AMOLED display, and 5000mAh battery.",
  "shortDescription": "200MP camera, 6.8\" AMOLED, 5000mAh",
  "categoryId": "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c",
  "vendorId": "vendor:0192d4e7-4d5e-7b7c-9e9f-1a2b3c4d5e6f",
  "brand": "Samsung",
  "price": {
    "amount": 89999,
    "currency": "INR",
    "compareAt": 99999
  },
  "images": [
    {
      "url": "/assets/products/galaxy-ultra-front.jpg",
      "alt": "Galaxy Ultra Pro front view",
      "isPrimary": true
    },
    {
      "url": "/assets/products/galaxy-ultra-back.jpg",
      "alt": "Galaxy Ultra Pro back view",
      "isPrimary": false
    }
  ],
  "attributes": {
    "color": "Phantom Black",
    "storage": "256GB",
    "ram": "12GB",
    "display": "6.8 inch AMOLED",
    "battery": "5000mAh",
    "os": "Android 15"
  },
  "tags": ["smartphone", "5g", "flagship", "camera", "samsung"],
  "inventory": {
    "quantity": 150,
    "reserved": 12,
    "warehouse": "HYD-WH-01"
  },
  "ratings": {
    "average": 4.6,
    "count": 2341
  },
  "embedding": [0.023, -0.156, 0.891, 0.445],
  "status": "active",
  "createdAt": "2025-03-01T08:00:00Z",
  "updatedAt": "2025-05-18T12:30:00Z"
}
```

**Note:** The `embedding` field contains a 384-dimensional FLOAT32 vector (truncated above for readability).

### 17.4 Vendors

```json
{
  "id": "vendor:0192d4e7-4d5e-7b7c-9e9f-1a2b3c4d5e6f",
  "name": "TechWorld Electronics",
  "slug": "techworld-electronics",
  "email": "support@techworld.in",
  "phone": "+91-4012345678",
  "logo": "/assets/vendors/techworld-logo.png",
  "rating": 4.7,
  "totalProducts": 342,
  "totalSales": 15420,
  "address": {
    "street": "Plot 15, HITEC City",
    "city": "Hyderabad",
    "state": "Telangana",
    "postalCode": "500081",
    "country": "IN",
    "lat": 17.4435,
    "lng": 78.3772
  },
  "verified": true,
  "joinedAt": "2024-06-15T00:00:00Z"
}
```

### 17.5 Orders

```json
{
  "id": "order:0192d4e8-5e6f-7c8d-8a0b-2c3d4e5f6a7b",
  "userId": "user:0192d4e0-7b3a-7f5c-9e1a-4b8c2d6f0a1e",
  "status": "confirmed",
  "items": [
    {
      "productId": "product:0192d4e6-2c4e-7a6b-8d8f-0a1b2c3d4e5f",
      "sku": "ELEC-PHN-SAM-001",
      "name": "Galaxy Ultra Pro 256GB",
      "quantity": 1,
      "price": 89999,
      "vendorId": "vendor:0192d4e7-4d5e-7b7c-9e9f-1a2b3c4d5e6f"
    }
  ],
  "subtotal": 89999,
  "discount": 5000,
  "couponCode": "VALKEY10",
  "tax": 15300,
  "shipping": 0,
  "total": 100299,
  "shippingAddress": {
    "street": "42 MG Road, Banjara Hills",
    "city": "Hyderabad",
    "state": "Telangana",
    "postalCode": "500034",
    "country": "IN",
    "lat": 17.4156,
    "lng": 78.4347
  },
  "payment": {
    "method": "upi",
    "transactionId": "txn_abc123",
    "status": "captured"
  },
  "delivery": {
    "estimatedAt": "2025-05-25T18:00:00Z",
    "trackingId": "DEL-HYD-98765",
    "currentLat": 17.4300,
    "currentLng": 78.4100,
    "status": "in_transit"
  },
  "createdAt": "2025-05-22T09:15:00Z",
  "updatedAt": "2025-05-22T10:00:00Z"
}
```

### 17.6 Coupons

```json
{
  "code": "VALKEY10",
  "type": "percentage",
  "value": 10,
  "minOrderAmount": 50000,
  "maxDiscount": 10000,
  "validFrom": "2025-05-01T00:00:00Z",
  "validUntil": "2025-06-30T23:59:59Z",
  "usageLimit": 1000,
  "usedCount": 342,
  "applicableCategories": [
    "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
    "category:0192d4e3-7b1c-7d4e-8a2f-9c3b5d6e0f1a"
  ],
  "active": true
}
```

### 17.7 Ads

```json
{
  "id": "ad:0192d4e9-6f7a-7d8e-9b0c-3d4e5f6a7b8c",
  "vendorId": "vendor:0192d4e7-4d5e-7b7c-9e9f-1a2b3c4d5e6f",
  "title": "Summer Electronics Sale",
  "imageUrl": "/assets/ads/summer-sale.jpg",
  "targetUrl": "/shop?sale=summer",
  "targetCategories": [
    "category:0192d4e2-1f5a-7c3d-9b2e-8a4f6d0c1e3b",
    "category:0192d4e2-3a7b-7e1f-8c4d-2b6a9f0e5d7c"
  ],
  "targetKeywords": ["phone", "laptop", "gadget"],
  "bidAmount": 500,
  "dailyBudget": 50000,
  "status": "active"
}
```

---

## 18. Testing Strategy

### 18.1 Unit Tests

**Framework:** Jest with ts-jest transformer

**Scope:** Test service logic in isolation by mocking the ioredis client.

**File Naming:** `*.test.ts` alongside source files or in `tests/unit/` directory.

**Example structure:**
```
tests/unit/
  services/
    authService.test.ts
    cartService.test.ts
    productService.test.ts
    checkoutService.test.ts
    searchService.test.ts
    trendingService.test.ts
    rateLimitService.test.ts
    recommendationService.test.ts
  middleware/
    auth.test.ts
    rateLimiter.test.ts
    errorHandler.test.ts
  utils/
    id.test.ts
    helpers.test.ts
```

**Mocking pattern:**
```typescript
import { jest } from '@jest/globals';

// Mock ioredis
jest.mock('ioredis', () => {
  return jest.fn().mockImplementation(() => ({
    get: jest.fn(),
    set: jest.fn(),
    del: jest.fn(),
    hgetall: jest.fn(),
    zadd: jest.fn(),
    zrevrange: jest.fn(),
    call: jest.fn(), // For JSON.SET, JSON.GET, FT.SEARCH
    pipeline: jest.fn().mockReturnThis(),
    exec: jest.fn(),
  }));
});
```

### 18.2 Integration Tests

**Approach:** Test against a real Valkey instance running in Docker.

**Setup:**
```typescript
// tests/helpers/valkey.ts
import Redis from 'ioredis';

let testValkey: Redis;

export async function setupTestValkey(): Promise<Redis> {
  testValkey = new Redis(process.env.TEST_VALKEY_URL || 'redis://localhost:6380');
  await testValkey.flushall(); // Clean state
  return testValkey;
}

export async function teardownTestValkey(): Promise<void> {
  await testValkey.flushall();
  await testValkey.quit();
}
```

**Docker command for test Valkey:**
```bash
docker run -d --name valkey-test -p 6380:6379 valkey/valkey-bundle:9-alpine
```

**Integration test scope:**
- Verify Lua scripts execute correctly
- Verify search indexes return expected results
- Test multi-step flows (e.g., add to cart then apply coupon then checkout)
- Test TTL-based expiration behavior
- Test concurrent access patterns (inventory reservation)

### 18.3 Seed Scripts

**Purpose:** Populate Valkey with realistic test data matching the data contracts.

**Script:** `src/scripts/seed.ts`

**Seed data includes:**
- 5 top-level categories with 3-4 subcategories each
- 3 vendors
- 50+ products across categories (with embeddings)
- 5 test users with addresses
- 5 coupon codes with various rules
- 3 warehouse locations
- Sample orders in various states
- Autocomplete suggestions for all product names

**Run command:**
```bash
npx ts-node src/scripts/seed.ts
```

### 18.4 Performance Tests

**Purpose:** Verify latency targets from the performance requirements.

**Approach:** Use a simple benchmarking script that:
1. Executes each operation type N times (e.g., 1000)
2. Measures p50, p95, p99 latencies
3. Asserts against target thresholds

**Targets to verify:**

| Test | Operation | Target |
|------|-----------|--------|
| Key-value read | `GET session:{token}` | < 1ms |
| JSON read | `JSON.GET product:{id}` | < 5ms |
| Full-text search | `FT.SEARCH idx:products "galaxy"` | < 10ms |
| Vector search | `FT.SEARCH idx:product_vectors KNN 10` | < 10ms |
| Geo query | `GEOSEARCH warehouses BYRADIUS 15 km` | < 5ms |
| Rate limit check | Token bucket Lua script | < 2ms |

### 18.5 Test Commands

```bash
# Run all unit tests
npm test

# Run unit tests in watch mode
npm run test:watch

# Run integration tests (requires running Valkey)
npm run test:integration

# Run performance benchmarks
npm run test:perf

# Run with coverage
npm run test:coverage
```

---

## 19. Deployment and DevOps

### 19.1 Docker Compose

```yaml
# docker-compose.yml
version: '3.8'

services:
  valkey:
    image: valkey/valkey-bundle:9-alpine
    ports:
      - "6379:6379"
    volumes:
      - valkey_data:/data
    healthcheck:
      test: ["CMD", "valkey-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 5
    command: valkey-server --save 60 1 --loglevel warning

  backend:
    build:
      context: ./backend
      dockerfile: Dockerfile
    ports:
      - "4000:4000"
    environment:
      - NODE_ENV=production
      - PORT=4000
      - VALKEY_URL=redis://valkey:6379
      - JWT_SECRET=${JWT_SECRET:-dev-secret-change-in-production}
      - CORS_ORIGIN=http://localhost:3000
    depends_on:
      valkey:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:4000/api/health"]
      interval: 30s
      timeout: 10s
      retries: 3

  frontend:
    build:
      context: ./frontend
      dockerfile: Dockerfile
    ports:
      - "3000:80"
    depends_on:
      - backend

volumes:
  valkey_data:
```

### 19.2 Backend Dockerfile

```dockerfile
# backend/Dockerfile
FROM node:20-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src/ ./src/
RUN npm run build

FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci --production
COPY --from=builder /app/dist ./dist
EXPOSE 4000
CMD ["node", "dist/server.js"]
```

### 19.3 Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `4000` | Backend server port |
| `NODE_ENV` | `development` | Environment (development/production) |
| `VALKEY_URL` | `redis://localhost:6379` | Valkey connection URL |
| `JWT_SECRET` | (required in prod) | Secret for signing session tokens |
| `CORS_ORIGIN` | `http://localhost:3000` | Allowed CORS origin |
| `LOG_LEVEL` | `info` | Logging level (debug/info/warn/error) |
| `RATE_LIMIT_ENABLED` | `true` | Enable/disable rate limiting |
| `METRICS_ENABLED` | `true` | Enable/disable metrics collection |

### 19.4 Health Check Endpoints

#### GET `/api/health`

Returns overall application health status.

**Response (200 OK):**
```json
{
  "status": "healthy",
  "timestamp": "2025-05-22T10:00:00Z",
  "version": "1.0.0",
  "uptime": 86400,
  "checks": {
    "valkey": { "status": "up", "latency": 1 },
    "memory": { "used": 128000000, "limit": 512000000 }
  }
}
```

**Response (503 Service Unavailable):**
```json
{
  "status": "unhealthy",
  "timestamp": "2025-05-22T10:00:00Z",
  "checks": {
    "valkey": { "status": "down", "error": "Connection refused" }
  }
}
```

#### GET `/api/health/ready`

Readiness probe - indicates the service is ready to accept traffic.

#### GET `/api/health/live`

Liveness probe - indicates the process is running.

### 19.5 Data Seeding for Development

```bash
# Start all services
docker compose up -d

# Wait for Valkey to be healthy
docker compose exec valkey valkey-cli ping

# Run seed script
docker compose exec backend node dist/scripts/seed.js

# Or during development (outside Docker)
VALKEY_URL=redis://localhost:6379 npx ts-node src/scripts/seed.ts
```

### 19.6 Development Workflow

```bash
# Start Valkey
docker run -d --name valkey -p 6379:6379 valkey/valkey-bundle:9-alpine

# Install dependencies
cd backend && npm install

# Run in development mode (with hot reload)
npm run dev

# Run seed data
npm run seed

# Create search indexes
npm run create-indexes

# Run tests
npm test
```

### 19.7 Scripts in package.json

```json
{
  "scripts": {
    "dev": "ts-node-dev --respawn src/server.ts",
    "build": "tsc",
    "start": "node dist/server.js",
    "test": "jest --testPathPattern=unit",
    "test:watch": "jest --watch --testPathPattern=unit",
    "test:integration": "jest --testPathPattern=integration",
    "test:perf": "ts-node tests/performance/benchmark.ts",
    "test:coverage": "jest --coverage",
    "seed": "ts-node src/scripts/seed.ts",
    "create-indexes": "ts-node src/scripts/createIndexes.ts",
    "lint": "eslint src/",
    "typecheck": "tsc --noEmit"
  }
}
```

---

## Appendix A: Complete Valkey Key Reference

| Key Pattern | Data Type | Module | TTL | Subsystem |
|-------------|-----------|--------|-----|-----------|
| `user:{id}` | JSON | JSON | - | Auth |
| `user_email:{email}` | String | Core | - | Auth |
| `session:{token}` | String | Core | 24h | Auth |
| `login_attempts:{email}` | String | Core | 15min | Auth |
| `product:{id}` | JSON | JSON | - | Catalog |
| `category:{id}` | JSON | JSON | - | Catalog |
| `vendor:{id}` | JSON | JSON | - | Catalog |
| `category_products:{catId}` | Sorted Set | Core | - | Catalog |
| `brand_products:{brand}` | Set | Core | - | Catalog |
| `price_index` | Sorted Set | Core | - | Catalog |
| `cart:{userId}` | Hash | Core | 7d | Cart |
| `cart:guest:{sessionId}` | Hash | Core | 7d | Cart |
| `coupon:{code}` | JSON | JSON | - | Cart |
| `coupon_used:{code}` | Set | Core | - | Cart |
| `trending:global:{window}` | Sorted Set | Core | varies | Trending |
| `trending:category:{catId}:{window}` | Sorted Set | Core | varies | Trending |
| `ad:{id}` | JSON | JSON | - | Ads |
| `ads:category:{catId}` | Sorted Set | Core | - | Ads |
| `ad_impressions:{adId}:{date}` | String | Core | 24h | Ads |
| `ad_clicks:{adId}:{date}` | String | Core | 24h | Ads |
| `ad_freq:{userId}:{adId}:{date}` | String | Core | 24h | Ads |
| `ad_spend:{adId}:{date}` | String | Core | 24h | Ads |
| `idx:products` | Index | Search | - | Search |
| `idx:product_vectors` | Index | Search | - | Vector |
| `autocomplete` | Suggestion | Search | - | Search |
| `metrics:*` | Various | Core | varies | Analytics |
| `active_users:{date}:{hour}` | HyperLogLog | Core | 24h | Analytics |
| `logs:app` | Stream | Core | MAXLEN | Observability |
| `errors:24h` | Sorted Set | Core | 24h | Observability |
| `trace:{traceId}` | JSON | JSON | 1h | Observability |
| `reservation:{orderId}:{productId}` | String | Core | 10min | Checkout |
| `idempotency:{key}` | String | Core | 24h | Checkout |
| `order:{id}` | JSON | JSON | - | Checkout |
| `user_orders:{userId}` | Sorted Set | Core | - | Checkout |
| `warehouses` | Geo Set | Core | - | Delivery |
| `delivery_agents` | Geo Set | Core | - | Delivery |
| `delivery:{trackingId}` | JSON | JSON | - | Delivery |
| `ratelimit:*` | Various | Core | varies | Rate Limit |
| `user_history:{userId}` | List | Core | - | Recommendations |
| `copurchase:{productId}` | Sorted Set | Core | - | Recommendations |
| `user_affinity:{userId}` | Sorted Set | Core | - | Recommendations |
| `user_purchased:{userId}` | Set | Core | - | Recommendations |
| `conversation:{sessionId}` | JSON | JSON | 30min | Agent |
| `user_preferences:{userId}` | JSON | JSON | - | Agent |

---

## Appendix B: API Endpoint Summary

| # | Method | Path | Subsystem |
|---|--------|------|-----------|
| 1 | POST | `/api/auth/register` | Auth |
| 2 | POST | `/api/auth/login` | Auth |
| 3 | POST | `/api/auth/logout` | Auth |
| 4 | GET | `/api/auth/me` | Auth |
| 5 | POST | `/api/auth/refresh` | Auth |
| 6 | GET | `/api/products` | Catalog |
| 7 | GET | `/api/products/:id` | Catalog |
| 8 | POST | `/api/products` | Catalog |
| 9 | PATCH | `/api/products/:id` | Catalog |
| 10 | GET | `/api/categories` | Catalog |
| 11 | GET | `/api/categories/:id/products` | Catalog |
| 12 | GET | `/api/vendors/:id/products` | Catalog |
| 13 | GET | `/api/cart` | Cart |
| 14 | POST | `/api/cart/items` | Cart |
| 15 | PATCH | `/api/cart/items/:productId` | Cart |
| 16 | DELETE | `/api/cart/items/:productId` | Cart |
| 17 | DELETE | `/api/cart` | Cart |
| 18 | POST | `/api/cart/coupon` | Cart |
| 19 | DELETE | `/api/cart/coupon` | Cart |
| 20 | GET | `/api/trending` | Trending |
| 21 | GET | `/api/trending/:categoryId` | Trending |
| 22 | POST | `/api/events/view` | Trending |
| 23 | POST | `/api/events/add-to-cart` | Trending |
| 24 | POST | `/api/events/purchase` | Trending |
| 25 | GET | `/api/ads` | Ads |
| 26 | POST | `/api/ads/:adId/impression` | Ads |
| 27 | POST | `/api/ads/:adId/click` | Ads |
| 28 | POST | `/api/ads` | Ads |
| 29 | GET | `/api/ads/:adId/stats` | Ads |
| 30 | GET | `/api/search` | Search |
| 31 | GET | `/api/search/suggest` | Search |
| 32 | GET | `/api/search/facets` | Search |
| 33 | GET | `/api/search/semantic` | Vector |
| 34 | GET | `/api/products/:id/similar` | Vector |
| 35 | POST | `/api/search/by-image` | Vector |
| 36 | GET | `/metrics` | Analytics |
| 37 | GET | `/api/analytics/dashboard` | Analytics |
| 38 | GET | `/api/analytics/revenue` | Analytics |
| 39 | GET | `/api/analytics/orders` | Analytics |
| 40 | GET | `/api/analytics/active-users` | Analytics |
| 41 | GET | `/api/observability/logs` | Observability |
| 42 | GET | `/api/observability/traces/:traceId` | Observability |
| 43 | GET | `/api/observability/errors` | Observability |
| 44 | GET | `/api/observability/health` | Observability |
| 45 | POST | `/api/checkout/start` | Checkout |
| 46 | POST | `/api/checkout/payment` | Checkout |
| 47 | POST | `/api/checkout/confirm` | Checkout |
| 48 | POST | `/api/checkout/cancel` | Checkout |
| 49 | GET | `/api/orders` | Checkout |
| 50 | GET | `/api/orders/:id` | Checkout |
| 51 | GET | `/api/delivery/:trackingId` | Delivery |
| 52 | GET | `/api/delivery/:trackingId/track` | Delivery |
| 53 | POST | `/api/delivery/:trackingId/location` | Delivery |
| 54 | GET | `/api/delivery/check-serviceability` | Delivery |
| 55 | GET | `/api/delivery/eta` | Delivery |
| 56 | GET | `/api/recommendations/personalized` | Recommendations |
| 57 | GET | `/api/recommendations/similar/:productId` | Recommendations |
| 58 | GET | `/api/recommendations/recently-viewed` | Recommendations |
| 59 | GET | `/api/recommendations/trending-for-you` | Recommendations |
| 60 | POST | `/api/recommendations/events` | Recommendations |
| 61 | POST | `/api/agent/search` | Agent |
| 62 | GET | `/api/agent/conversation/:sessionId` | Agent |
| 63 | POST | `/api/agent/feedback` | Agent |
| 64 | GET | `/api/health` | Infrastructure |
| 65 | GET | `/api/health/ready` | Infrastructure |
| 66 | GET | `/api/health/live` | Infrastructure |

---

*End of specification. This document is self-contained and provides all information needed to implement the backend without referencing external documents.*
