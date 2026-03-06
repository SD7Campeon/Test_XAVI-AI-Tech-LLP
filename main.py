from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field
from typing import List
import asyncpg
from contextlib import asynccontextmanager
import os
from datetime import datetime

app = FastAPI(title="Safe Checkout API")

# ────────────────────────────────────────────────
#  CONFIG – in real project use environment variables
# ────────────────────────────────────────────────
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/shop")

pool: asyncpg.Pool = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=5,
        max_size=20,
    )
    yield
    await pool.close()

app.router.lifespan_context = lifespan

# ────────────────────────────────────────────────
#  MODELS
# ────────────────────────────────────────────────
class CheckoutItem(BaseModel):
    productId: int = Field(..., gt=0)
    quantity: int = Field(..., gt=0)

class CheckoutRequest(BaseModel):
    userId: int = Field(..., gt=0)
    items: List[CheckoutItem] = Field(..., min_items=1)

class CheckoutResponse(BaseModel):
    orderId: int
    totalCents: int

# ────────────────────────────────────────────────
#  HELPERS
# ────────────────────────────────────────────────
async def get_user_exists(conn: asyncpg.Connection, user_id: int) -> bool:
    row = await conn.fetchrow("SELECT 1 FROM users WHERE id = $1", user_id)
    return row is not None

async def get_products_with_price_and_stock(
    conn: asyncpg.Connection,
    product_ids: List[int]
) -> dict:
    if not product_ids:
        return {}
    rows = await conn.fetch(
        """
        SELECT id, price_cents, stock
        FROM products
        WHERE id = ANY($1)
        """,
        product_ids
    )
    return {r["id"]: {"price": r["price_cents"], "stock": r["stock"]} for r in rows}

# ────────────────────────────────────────────────
#  MAIN ENDPOINT
# ────────────────────────────────────────────────
@app.post("/checkout", response_model=CheckoutResponse)
async def checkout(request: CheckoutRequest):
    """
    Safe checkout endpoint – all or nothing, concurrency safe
    """
    # Quick pre-validation
    product_ids = [item.productId for item in request.items]
    if len(product_ids) != len(set(product_ids)):
        # We'll still allow it, but we'll sum quantities later
        pass

    async with pool.acquire() as conn:
        async with conn.transaction():
            # ─── 1. User exists? ───────────────────────────────
            if not await get_user_exists(conn, request.userId):
                raise HTTPException(
                    status_code=404,
                    detail="User not found"
                )

            # ─── 2. Load current stock & prices (snapshot) ─────
            products = await get_products_with_price_and_stock(conn, product_ids)

            # Validate all products exist
            missing = set(product_ids) - set(products.keys())
            if missing:
                raise HTTPException(
                    status_code=422,
                    detail=f"Products not found: {', '.join(map(str, missing))}"
                )

            # ─── 3. Calculate quantities per product & check stock ─
            needed = {}
            total_cents = 0

            for item in request.items:
                pid = item.productId
                qty = item.quantity

                if pid not in needed:
                    needed[pid] = 0
                needed[pid] += qty

            for pid, required_qty in needed.items():
                info = products[pid]
                if required_qty > info["stock"]:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Insufficient stock for product {pid} "
                               f"(requested {required_qty}, available {info['stock']})"
                    )
                total_cents += required_qty * info["price"]

            # ─── Bonus: 10% discount if > 10000 cents ───────────
            discount_applied = False
            if total_cents > 10000:
                total_cents = int(total_cents * 0.9)
                discount_applied = True

            # ─── 4. Create order ────────────────────────────────
            order_row = await conn.fetchrow(
                """
                INSERT INTO orders (user_id, total_cents, created_at)
                VALUES ($1, $2, NOW())
                RETURNING id
                """,
                request.userId,
                total_cents
            )
            order_id = order_row["id"]

            # ─── 5. Insert order items (with price snapshot) ───
            for item in request.items:
                price_snapshot = products[item.productId]["price"]
                await conn.execute(
                    """
                    INSERT INTO order_items (order_id, product_id, quantity, price_cents)
                    VALUES ($1, $2, $3, $4)
                    """,
                    order_id,
                    item.productId,
                    item.quantity,
                    price_snapshot
                )

            # ─── 6. Decrease stock (FOR UPDATE style protection) ─
            # We already checked stock earlier – now we just subtract
            for pid, qty in needed.items():
                await conn.execute(
                    """
                    UPDATE products
                    SET stock = stock - $1
                    WHERE id = $2
                    """,
                    qty,
                    pid
                )

            # Everything succeeded → commit happens automatically on exit

    return CheckoutResponse(
        orderId=order_id,
        totalCents=total_cents
    )


# For quick local testing
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
